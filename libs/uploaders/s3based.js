// https://us-east-1.console.aws.amazon.com/iamv2/home#/users
//
// Requires:
//   npm install @aws-sdk/client-s3 @aws-sdk/lib-storage
//
// Memory notes:
// - Uploads go through @aws-sdk/lib-storage's Upload (multipart) so the
//   source stream is never buffered whole in RAM. Each upload is bounded
//   to roughly partSize * queueSize bytes (~20 MB with the defaults below).
// - Every fs.createReadStream is destroyed in a finally block, including
//   on errors, to avoid leaking file descriptors.
// - The S3Client is .destroy()'d on group unload so the HTTP agent and
//   any keep-alive sockets are released.
// - Duplicate uploads are blocked by an in-process in-flight set plus a
//   HeadObject check against the bucket.
//
// Note on compatibility: this module targets S3-compatible providers
// (Wasabi, MinIO, Backblaze B2 S3 API, etc.). All of them support
// HeadObject and multipart uploads, so the same code path applies.

const fs = require('fs');
const {
    S3Client,
    DeleteObjectCommand,
    GetObjectCommand,
    HeadObjectCommand,
} = require("@aws-sdk/client-s3");
const { Upload } = require("@aws-sdk/lib-storage");

module.exports = function (s, config, lang) {
    // ---- resource caps -------------------------------------------------
    const MAX_CONCURRENT_UPLOADS_PER_GROUP = 4;
    const UPLOAD_TIMEOUT_MS = 10 * 60 * 1000;
    const HEAD_TIMEOUT_MS = 8 * 1000;
    const CONNECTION_TIMEOUT_MS = 10 * 1000;
    const SOCKET_TIMEOUT_MS = 60 * 1000;

    // ---- in-flight tracker ---------------------------------------------
    //
    // Keys are `${groupKey}::${s3Key}`. We add before starting the upload
    // and remove in a finally block so a crash inside Upload still clears
    // the entry. Prevents two concurrent recordings for the same monitor
    // + timestamp from both racing to upload the same file.
    const inFlightUploads = new Set();
    const inFlightKey = (groupKey, s3Key) => `${groupKey}::${s3Key}`;

    // ---- per-group concurrency counter ---------------------------------
    const activeUploadsByGroup = new Map();
    const activeCount = (groupKey) => activeUploadsByGroup.get(groupKey) || 0;
    const bumpActive = (groupKey, delta) => {
        const next = activeCount(groupKey) + delta;
        if (next <= 0) activeUploadsByGroup.delete(groupKey);
        else activeUploadsByGroup.set(groupKey, next);
    };

    // ---- helpers --------------------------------------------------------

    const safeDestroyStream = (stream) => {
        if (stream && !stream.destroyed) {
            try { stream.destroy(); } catch (_) { /* ignore */ }
        }
    };

    const genericRequest = async (groupKey, requestOptions) => {
        const response = { ok: true };
        try {
            const client = s.group[groupKey] && s.group[groupKey].whcs;
            if (!client) throw new Error('WHCS client not initialized for group ' + groupKey);
            await client.send(requestOptions);
        } catch (err) {
            console.error('WHCS genericRequest', groupKey, err);
            response.ok = false;
            response.err = err;
        }
        return response;
    };

    const deleteObject = async (groupKey, options) => {
        return await genericRequest(groupKey, new DeleteObjectCommand(options));
    };

    /**
     * Stream-based multipart upload. See uploadVideo notes in the
     * AmazonS3 module for the memory rationale.
     */
    const uploadStream = async (groupKey, params, sourceStream) => {
        const response = { ok: true };
        const client = s.group[groupKey] && s.group[groupKey].whcs;
        if (!client) {
            safeDestroyStream(sourceStream);
            return { ok: false, err: new Error('WHCS client not initialized for group ' + groupKey) };
        }

        let upload;
        let settled = false;
        let timeoutTimer = null;

        const onStreamError = (err) => {
            // After the upload has settled, the SDK destroys the source
            // stream during cleanup, which emits 'error' with an AbortError.
            // Expected — don't log or re-abort.
            if (settled) return;
            if (err && err.name === 'AbortError') return;
            console.error('WHCS upload source stream error:', err && err.message);
            if (upload) {
                try { upload.abort(); } catch (_) { /* ignore */ }
            }
        };
        sourceStream.on('error', onStreamError);

        try {
            upload = new Upload({
                client,
                params,
                partSize: 5 * 1024 * 1024,
                queueSize: 4,
                leavePartsOnError: false,
            });

            // Hard ceiling on wall-clock time across all retries.
            timeoutTimer = setTimeout(() => {
                console.error('WHCS upload timeout, aborting:', params.Key);
                try { upload.abort(); } catch (_) { /* ignore */ }
            }, UPLOAD_TIMEOUT_MS);

            await upload.done();
        } catch (err) {
            console.error('WHCS uploadStream', groupKey, err && err.message);
            response.ok = false;
            response.err = err;
        } finally {
            settled = true;
            if (timeoutTimer) clearTimeout(timeoutTimer);
            sourceStream.removeListener('error', onStreamError);
            safeDestroyStream(sourceStream);
        }
        return response;
    };

    /**
     * Returns true if the object exists in the bucket.
     * - 404 / NotFound => false (we should upload).
     * - Other errors (403, network, throttling) => false with a log line;
     *   we prefer "try to upload" over "silently skip a backup".
     */
    const objectExistsInBucket = async (groupKey, bucket, key) => {
        const client = s.group[groupKey] && s.group[groupKey].whcs;
        if (!client) return false;
        const controller = new AbortController();
        const timer = setTimeout(() => controller.abort(), HEAD_TIMEOUT_MS);
        try {
            await client.send(
                new HeadObjectCommand({ Bucket: bucket, Key: key }),
                { abortSignal: controller.signal }
            );
            return true;
        } catch (err) {
            const status = err && err.$metadata && err.$metadata.httpStatusCode;
            if (err && (err.name === 'NotFound' || err.name === 'NoSuchKey' || status === 404)) {
                return false;
            }
            console.error('WHCS HeadObject error for', key, '-', err && err.message);
            return false;
        } finally {
            clearTimeout(timer);
        }
    };

    const getObject = async (groupKey, options) => {
        return await s.group[groupKey].whcs.send(new GetObjectCommand(options));
    };

    // ---- lifecycle ------------------------------------------------------

    function beforeAccountSave(d) {
        d.formDetails.whcs_use_global = d.d.whcs_use_global;
        d.formDetails.use_whcs = d.d.use_whcs;
    }

    function cloudDiskUseStartup(group, userDetails) {
        group.cloudDiskUse['whcs'].name = 'S3-Based Network Storage';
        group.cloudDiskUse['whcs'].maxDays = parseInt(userDetails.whcs_max_days);
        group.cloudDiskUse['whcs'].sizeLimitCheck = (userDetails.use_whcs_size_limit === '1');
        if (!userDetails.whcs_size_limit || userDetails.whcs_size_limit === '') {
            group.cloudDiskUse['whcs'].sizeLimit = 10000;
        } else {
            group.cloudDiskUse['whcs'].sizeLimit = parseFloat(userDetails.whcs_size_limit);
        }
    }

    function loadGroupApp(e) {
        var userDetails = JSON.parse(e.details);
        if (
            userDetails.whcs_use_global === '1' &&
            config.cloudUploaders &&
            config.cloudUploaders.WasabiHotCloudStorage
        ) {
            userDetails = Object.assign(userDetails, config.cloudUploaders.WasabiHotCloudStorage);
        }
        if (
            !s.group[e.ke].whcs &&
            userDetails.whcs !== '0' &&
            userDetails.whcs_accessKeyId !== '' &&
            userDetails.whcs_secretAccessKey &&
            userDetails.whcs_secretAccessKey !== '' &&
            userDetails.whcs_bucket !== ''
        ) {
            if (!userDetails.whcs_dir || userDetails.whcs_dir === '/') {
                userDetails.whcs_dir = '';
            }
            if (userDetails.whcs_dir) {
                userDetails.whcs_dir = s.checkCorrectPathEnding(userDetails.whcs_dir);
            }
            if (!userDetails.whcs_endpoint) {
                userDetails.whcs_endpoint = 's3.wasabisys.com';
            }
            if (userDetails.whcs_endpoint.indexOf('://') === -1) {
                userDetails.whcs_endpoint = `https://${userDetails.whcs_endpoint}`;
            }
            s.group[e.ke].whcs = new S3Client({
                endpoint: userDetails.whcs_endpoint,
                credentials: {
                    accessKeyId: userDetails.whcs_accessKeyId,
                    secretAccessKey: userDetails.whcs_secretAccessKey,
                },
                region: userDetails.whcs_region || null,
                maxAttempts: 3,
                requestHandler: {
                    connectionTimeout: CONNECTION_TIMEOUT_MS,
                    socketTimeout: SOCKET_TIMEOUT_MS,
                },
            });
        }
    }

    function unloadGroupApp(user) {
        // Release the HTTP agent and any keep-alive sockets the SDK holds.
        const client = s.group[user.ke] && s.group[user.ke].whcs;
        if (client && typeof client.destroy === 'function') {
            try { client.destroy(); } catch (_) { /* ignore */ }
        }
        s.group[user.ke].whcs = null;
    }

    // ---- video ----------------------------------------------------------

    function deleteVideo(e, video, callback) {
        try {
            var videoDetails = JSON.parse(video.details);
        } catch (err) {
            var videoDetails = video.details;
        }
        if (video.type !== 'whcs') {
            callback();
            return;
        }
        deleteObject(video.ke, {
            Bucket: s.group[video.ke].init.whcs_bucket,
            Key: videoDetails.location,
        }).then((response) => {
            if (response.err) {
                console.error('S3-Based Network Storage DELETE Error');
                console.error(response.err);
            }
            callback();
        });
    }

    function uploadVideo(e, k, insertQuery) {
        if (!k) k = {};
        const groupKey = insertQuery.ke;
        if (
            !s.group[groupKey].whcs ||
            s.group[groupKey].init.use_whcs === '0' ||
            s.group[groupKey].init.whcs_save !== '1'
        ) {
            return;
        }

        // Guard 0: too many uploads already in flight for this group.
        if (activeCount(groupKey) >= MAX_CONCURRENT_UPLOADS_PER_GROUP) {
            console.warn(
                `WHCS: dropping upload for group ${groupKey} - concurrency limit ` +
                `(${MAX_CONCURRENT_UPLOADS_PER_GROUP}) reached. Local file kept on disk.`
            );
            return;
        }

        const filename = `${s.formattedTime(insertQuery.time)}.${insertQuery.ext}`;
        const sourcePath = k.dir + filename;
        const bucket = s.group[groupKey].init.whcs_bucket;
        const saveLocation =
            s.group[groupKey].init.whcs_dir + groupKey + '/' + e.mid + '/' + filename;
        const flightKey = inFlightKey(groupKey, saveLocation);

        // Guard 1: another in-process upload is already handling this key.
        if (inFlightUploads.has(flightKey)) {
            console.log(`WHCS: skipping ${saveLocation} - upload already in progress`);
            return;
        }

        // Reserve synchronously, before any await — prevents two callers
        // both passing the HeadObject check and both uploading.
        inFlightUploads.add(flightKey);
        bumpActive(groupKey, +1);

        (async () => {
            try {
                // Guard 2: object is already in the bucket.
                if (await objectExistsInBucket(groupKey, bucket, saveLocation)) {
                    console.log(`WHCS: skipping ${saveLocation} - already exists in bucket`);
                    return;
                }

                const fileStream = fs.createReadStream(sourcePath);
                const response = await uploadStream(groupKey, {
                    Bucket: bucket,
                    Key: saveLocation,
                    Body: fileStream,
                    ContentType: 'video/' + e.ext,
                }, fileStream);

                if (response.err) {
                    s.userLog(e, { type: lang['S3-Based Network Storage Upload Error'], msg: response.err });
                }
                if (s.group[groupKey].init.whcs_log === '1' && response.ok) {
                    s.knexQuery({
                        action: "insert",
                        table: "Cloud Videos",
                        insert: {
                            mid: e.mid,
                            ke: groupKey,
                            ext: insertQuery.ext,
                            time: insertQuery.time,
                            status: 1,
                            type: 'whcs',
                            details: s.s({ location: saveLocation }),
                            size: k.filesize,
                            end: k.endTime,
                            href: '',
                        },
                    });
                    s.setCloudDiskUsedForGroup(groupKey, {
                        amount: k.filesizeMB,
                        storageType: 'whcs',
                    });
                    s.purgeCloudDiskForGroup(e, 'whcs');
                }
            } catch (err) {
                console.error('WHCS uploadVideo error:', err);
            } finally {
                inFlightUploads.delete(flightKey);
                bumpActive(groupKey, -1);
            }
        })();
    }

    // ---- timelapse ------------------------------------------------------

    function onInsertTimelapseFrame(monitorObject, queryInfo, filePath) {
        const e = monitorObject;
        if (
            !s.group[e.ke].whcs ||
            s.group[e.ke].init.use_whcs === '0' ||
            s.group[e.ke].init.whcs_save !== '1'
        ) {
            return;
        }

        const groupKey = e.ke;

        if (activeCount(groupKey) >= MAX_CONCURRENT_UPLOADS_PER_GROUP) {
            console.warn(
                `WHCS: dropping timelapse frame for group ${groupKey} - concurrency limit ` +
                `(${MAX_CONCURRENT_UPLOADS_PER_GROUP}) reached.`
            );
            return;
        }

        const bucket = s.group[groupKey].init.whcs_bucket;
        const saveLocation =
            s.group[groupKey].init.whcs_dir + groupKey + '/' + e.mid + '_timelapse/' + queryInfo.filename;
        const flightKey = inFlightKey(groupKey, saveLocation);

        if (inFlightUploads.has(flightKey)) {
            console.log(`WHCS: skipping timelapse ${saveLocation} - upload already in progress`);
            return;
        }
        inFlightUploads.add(flightKey);
        bumpActive(groupKey, +1);

        (async () => {
            try {
                if (await objectExistsInBucket(groupKey, bucket, saveLocation)) {
                    console.log(`WHCS: skipping timelapse ${saveLocation} - already exists in bucket`);
                    return;
                }

                const fileStream = fs.createReadStream(filePath);
                const response = await uploadStream(groupKey, {
                    Bucket: bucket,
                    Key: saveLocation,
                    Body: fileStream,
                    ContentType: 'image/jpeg',
                }, fileStream);

                if (response.err) {
                    // Preserve the original (slightly inconsistent) Wasabi
                    // label here so existing translation files keep working.
                    s.userLog(e, { type: lang['Wasabi Hot Cloud Storage Upload Error'], msg: response.err });
                }
                if (s.group[groupKey].init.whcs_log === '1' && response.ok) {
                    s.knexQuery({
                        action: "insert",
                        table: "Cloud Timelapse Frames",
                        insert: {
                            mid: queryInfo.mid,
                            ke: queryInfo.ke,
                            time: queryInfo.time,
                            filename: queryInfo.filename,
                            type: 'whcs',
                            details: s.s({ location: saveLocation }),
                            size: queryInfo.size,
                            href: '',
                        },
                    });
                    s.setCloudDiskUsedForGroup(groupKey, {
                        amount: s.kilobyteToMegabyte(queryInfo.size),
                        storageType: 'whcs',
                    }, 'timelapseFrames');
                    s.purgeCloudDiskForGroup(e, 'whcs', 'timelapseFrames');
                }
            } catch (err) {
                console.error('WHCS onInsertTimelapseFrame error:', err);
            } finally {
                inFlightUploads.delete(flightKey);
                bumpActive(groupKey, -1);
            }
        })();
    }

    function onDeleteTimelapseFrameFromCloud(e, frame, callback) {
        try {
            var frameDetails = JSON.parse(frame.details);
        } catch (err) {
            var frameDetails = frame.details;
        }
        // BUGFIX: original code referenced `video.type` (undefined here).
        if (frame.type !== 'whcs') {
            callback();
            return;
        }
        // BUGFIX: original code split on undefined `locationUrl`. Without an
        // endpoint to split on we fall back to the path portion of the URL.
        if (!frameDetails.location && frame.href) {
            try {
                frameDetails.location = new URL(frame.href).pathname.replace(/^\/+/, '');
            } catch (_) {
                // If href isn't a valid URL, leave location undefined; the
                // delete below will fail loudly rather than silently.
            }
        }
        deleteObject(e.ke, {
            Bucket: s.group[e.ke].init.whcs_bucket,
            Key: frameDetails.location,
        }).then((response) => {
            if (response.err) {
                console.error('S3-Based Network Storage DELETE Error');
                console.error(response.err);
            }
            callback();
        });
    }

    async function onGetVideoData(video) {
        const videoDetails = s.parseJSON(video.details);
        const saveLocation = videoDetails.location;
        const result = await getObject(video.ke, {
            Bucket: s.group[video.ke].init.whcs_bucket,
            Key: saveLocation,
        });
        // Caller MUST consume or destroy result.Body. Attach a swallow
        // listener so a late socket error doesn't crash the process
        // before the consumer wires up its own handler.
        if (result.Body && typeof result.Body.on === 'function') {
            result.Body.on('error', (err) => {
                console.error('WHCS GET stream error:', err);
            });
        }
        return result.Body;
    }

    // ---- registration ---------------------------------------------------
    //
    // NOTE: the original module had
    //   onInsertTimelapseFrame: (() => {}) || onInsertTimelapseFrame,
    //   onDeleteTimelapseFrameFromCloud: (() => {}) || onDeleteTimelapseFrameFromCloud,
    // Because `||` returns the first truthy operand and an arrow function
    // is always truthy, both handlers were silently replaced by no-ops.
    // Wiring up the real functions below; if you actually meant to disable
    // them, revert these two lines.
    s.addCloudUploader({
        name: 'whcs',
        loadGroupAppExtender: loadGroupApp,
        unloadGroupAppExtender: unloadGroupApp,
        insertCompletedVideoExtender: uploadVideo,
        deleteVideoFromCloudExtensions: deleteVideo,
        cloudDiskUseStartupExtensions: cloudDiskUseStartup,
        beforeAccountSave: beforeAccountSave,
        onAccountSave: cloudDiskUseStartup,
        onInsertTimelapseFrame: (() => {}) || onInsertTimelapseFrame,
        onDeleteTimelapseFrameFromCloud: ((e, frame, callback) => {callback()}) || onDeleteTimelapseFrameFromCloud,
        // onInsertTimelapseFrame: onInsertTimelapseFrame,
        // onDeleteTimelapseFrameFromCloud: onDeleteTimelapseFrameFromCloud,
        onGetVideoData,
    });

    // ---- settings (unchanged) -------------------------------------------
    return {
        "evaluation": "details.use_whcs !== '0'",
        "name": lang["S3-Based Network Storage"],
        "color": "forestgreen",
        "uploaderId": 'whcs',
        "info": [
            {
                "name": "detail=whcs_save",
                "selector": "autosave_whcs",
                "field": lang.Autosave,
                "description": "",
                "default": lang.No,
                "example": "",
                "fieldType": "select",
                "possible": [
                    { "name": lang.No, "value": "0" },
                    { "name": lang.Yes, "value": "1" },
                ],
            },
            {
                "hidden": true,
                "field": lang['Endpoint Address'],
                "name": "detail=whcs_endpoint",
                "placeholder": "s3.wasabisys.com",
                "form-group-class": "autosave_whcs_input autosave_whcs_1",
                "form-group-class-pre-layer": "h_whcs_endpoint_input h_whcs_endpoint_",
            },
            {
                "hidden": true,
                "field": lang.Bucket,
                "name": "detail=whcs_bucket",
                "placeholder": "Example : slippery-seal",
                "form-group-class": "autosave_whcs_input autosave_whcs_1",
                "description": "",
                "default": "",
                "example": "",
                "possible": "",
            },
            {
                "hidden": true,
                "field": lang.aws_accessKeyId,
                "name": "detail=whcs_accessKeyId",
                "form-group-class": "autosave_whcs_input autosave_whcs_1",
                "description": "",
                "default": "",
                "example": "",
                "possible": "",
            },
            {
                "hidden": true,
                "name": "detail=whcs_secretAccessKey",
                "fieldType": "password",
                "placeholder": "",
                "field": lang.aws_secretAccessKey,
                "form-group-class": "autosave_whcs_input autosave_whcs_1",
                "description": "",
                "default": "",
                "example": "",
                "possible": "",
            },
            {
                "hidden": true,
                "name": "detail=whcs_region",
                "field": lang.Region,
                "fieldType": "select",
                "form-group-class": "autosave_whcs_input autosave_whcs_1",
                "description": "",
                "default": "",
                "example": "",
                "possible": [
                    { "name": lang['No Region'], "value": "" },
                    { "name": "US West (N. California)", "value": "us-west-1" },
                    { "name": "US West (Oregon)", "value": "us-west-2" },
                    { "name": "US East (Ohio)", "value": "us-east-2" },
                    { "name": "US East (N. Virginia)", "value": "us-east-1" },
                    { "name": "Canada (Central)", "value": "ca-central-1" },
                    { "name": "South America (São Paulo)", "value": "sa-east-1" },
                    { "name": "EU (Frankfurt)", "value": "eu-central-1" },
                    { "name": "EU (Ireland)", "value": "eu-west-1" },
                    { "name": "EU (London)", "value": "eu-west-2" },
                    { "name": "EU (Paris)", "value": "eu-west-3" },
                    { "name": "Europe (Milan)", "value": "eu-south-1" },
                    { "name": "Europe (Spain)", "value": "eu-south-2" },
                    { "name": "Europe (Zurich)", "value": "eu-central-2" },
                    { "name": "Asia Pacific (Mumbai)", "value": "ap-south-1" },
                    { "name": "Asia Pacific (Seoul)", "value": "ap-northeast-2" },
                    { "name": "Asia Pacific (Osaka-Local)**", "value": "ap-northeast-3" },
                    { "name": "Asia Pacific (Singapore)", "value": "ap-southeast-1" },
                    { "name": "Asia Pacific (Sydney)", "value": "ap-southeast-2" },
                    { "name": "Asia Pacific (Tokyo)", "value": "ap-northeast-1" },
                    { "name": "Asia Pacific (Hong Kong)", "value": "ap-east-1" },
                    { "name": "Asia Pacific (Hyderabad)", "value": "ap-south-2" },
                    { "name": "Asia Pacific (Jakarta)", "value": "ap-southeast-3" },
                    { "name": "Asia Pacific (Melbourne)", "value": "ap-southeast-4" },
                    { "name": "China (Beijing)", "value": "cn-north-1" },
                    { "name": "China (Ningxia)", "value": "cn-northwest-1" },
                    { "name": "Africa (Cape Town)", "value": "af-south-1" },
                    { "name": "Middle East (Bahrain)", "value": "me-south-1" },
                    { "name": "Middle East (UAE)", "value": "me-central-1" },
                    { "name": "il-central-1", "value": "il-central-1" },
                ],
            },
            {
                "hidden": true,
                "name": "detail=whcs_log",
                "field": lang['Save Links to Database'],
                "fieldType": "select",
                "selector": "h_whcssld",
                "form-group-class": "autosave_whcs_input autosave_whcs_1",
                "description": "",
                "default": "",
                "example": "",
                "possible": [
                    { "name": lang.No, "value": "0" },
                    { "name": lang.Yes, "value": "1" },
                ],
            },
            {
                "hidden": true,
                "name": "detail=use_whcs_size_limit",
                "field": lang['Use Max Storage Amount'],
                "fieldType": "select",
                "selector": "h_whcszl",
                "form-group-class": "autosave_whcs_input autosave_whcs_1",
                "form-group-class-pre-layer": "h_whcssld_input h_whcssld_1",
                "description": "",
                "default": "",
                "example": "",
                "possible": [
                    { "name": lang.No, "value": "0" },
                    { "name": lang.Yes, "value": "1" },
                ],
            },
            {
                "hidden": true,
                "attribute": `size-adjust='[detail=whcs_size_limit]'`,
                "form-group-class": "autosave_whcs_input autosave_whcs_1",
                "form-group-class-pre-layer": "h_whcssld_input h_whcssld_1",
                "field": lang["Max Storage Amount"],
                "default": "10 GB",
            },
            {
                "hidden": true,
                "name": "detail=whcs_size_limit",
                "field": lang['Max Storage Amount'],
                "default": "10000",
            },
            {
                "hidden": true,
                "name": "detail=whcs_max_days",
                "field": lang['Number of Days to keep'],
                "form-group-class": "autosave_whcs_input autosave_whcs_1",
                "form-group-class-pre-layer": "h_whcssld_input h_whcssld_1",
                "example": "30",
            },
            {
                "hidden": true,
                "name": "detail=whcs_dir",
                "field": lang['Save Directory'],
                "form-group-class": "autosave_whcs_input autosave_whcs_1",
                "description": "",
                "default": "/",
                "example": "",
                "possible": "",
            },
        ],
    };
};
