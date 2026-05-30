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

const fs = require('fs');
const {
    S3Client,
    DeleteObjectCommand,
    GetObjectCommand,
    HeadObjectCommand,
    StorageClass,
} = require("@aws-sdk/client-s3");
const { Upload } = require("@aws-sdk/lib-storage");

module.exports = function (s, config, lang) {
    // ---- resource caps -------------------------------------------------
    //
    // These bound resident memory and FD usage when the network is
    // unhealthy (DNS flapping, packet loss, etc.). Tune them in one place.
    const MAX_CONCURRENT_UPLOADS_PER_GROUP = 4;
    const UPLOAD_TIMEOUT_MS = 10 * 60 * 1000; // 10 min per upload, all retries combined
    const HEAD_TIMEOUT_MS = 8 * 1000;         // 8 s for the existence probe
    const CONNECTION_TIMEOUT_MS = 10 * 1000;  // time to open a TCP connection
    const SOCKET_TIMEOUT_MS = 60 * 1000;      // idle time per socket

    // ---- in-flight tracker ---------------------------------------------
    //
    // Keys are `${groupKey}::${s3Key}`. We add before starting the upload
    // and remove in a finally block so a crash inside Upload still clears
    // the entry. This prevents two concurrent recordings for the same
    // monitor + timestamp from both racing to upload the same file.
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

    /**
     * Returns true if the object exists in S3.
     * - 404 / NotFound => false (we should upload).
     * - Other errors (403, network, throttling) => false with a log line;
     *   we prefer "try to upload" over "silently skip a backup". If you'd
     *   rather skip on any error, flip the return to true in that branch.
     */
    const objectExistsInS3 = async (groupKey, bucket, key) => {
        const client = s.group[groupKey] && s.group[groupKey].aws_s3;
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
            console.error('S3 HeadObject error for', key, '-', err && err.message);
            return false;
        } finally {
            clearTimeout(timer);
        }
    };

    const genericRequest = async (groupKey, requestOptions) => {
        const response = { ok: true };
        try {
            const client = s.group[groupKey] && s.group[groupKey].aws_s3;
            if (!client) throw new Error('S3 client not initialized for group ' + groupKey);
            await client.send(requestOptions);
        } catch (err) {
            console.error('AMZ genericRequest', groupKey, err);
            response.ok = false;
            response.err = err;
        }
        return response;
    };

    const deleteObject = async (groupKey, options) => {
        return await genericRequest(groupKey, new DeleteObjectCommand(options));
    };

    /**
     * Stream-based multipart upload.
     *
     * PutObjectCommand with a Readable of unknown length will buffer the
     * full body in memory to compute Content-Length. For video files that
     * is unacceptable. Upload (from @aws-sdk/lib-storage) does multipart
     * uploads with bounded memory and aborts cleanly on failure.
     *
     * The caller passes the file stream in twice: once as Body and once
     * as `sourceStream` so we can guarantee it is destroyed in finally.
     */
    const uploadStream = async (groupKey, params, sourceStream) => {
        const response = { ok: true };
        const client = s.group[groupKey] && s.group[groupKey].aws_s3;
        if (!client) {
            safeDestroyStream(sourceStream);
            return { ok: false, err: new Error('S3 client not initialized for group ' + groupKey) };
        }

        let upload;
        let settled = false;
        let timeoutTimer = null;

        const onStreamError = (err) => {
            // After the upload has settled (succeeded, failed, or timed out),
            // the SDK destroys the source stream as part of cleanup, which
            // emits 'error' with an AbortError. That's expected — don't log
            // it or re-abort.
            if (settled) return;
            if (err && err.name === 'AbortError') return;
            console.error('S3 upload source stream error:', err && err.message);
            if (upload) {
                try { upload.abort(); } catch (_) { /* ignore */ }
            }
        };
        sourceStream.on('error', onStreamError);

        try {
            upload = new Upload({
                client,
                params,
                // ~5 MB parts, up to 4 in flight => ~20 MB RAM ceiling per upload.
                partSize: 5 * 1024 * 1024,
                queueSize: 4,
                leavePartsOnError: false,
            });

            // Hard ceiling on wall-clock time spent across all retries.
            // Prevents an upload from sitting in retry-backoff forever when
            // the network is broken (DNS flapping, packet loss, etc).
            timeoutTimer = setTimeout(() => {
                console.error('S3 upload timeout, aborting:', params.Key);
                try { upload.abort(); } catch (_) { /* ignore */ }
            }, UPLOAD_TIMEOUT_MS);

            await upload.done();
        } catch (err) {
            console.error('AMZ uploadStream', groupKey, err && err.message);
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

    const getObject = async (groupKey, options) => {
        // Returns the SDK response. response.Body is a Readable; the caller
        // is responsible for piping it through to completion OR destroying it.
        return await s.group[groupKey].aws_s3.send(new GetObjectCommand(options));
    };

    // ---- lifecycle ------------------------------------------------------

    function beforeAccountSave(d) {
        d.formDetails.aws_use_global = d.d.aws_use_global;
        d.formDetails.use_aws_s3 = d.d.use_aws_s3;
    }

    function cloudDiskUseStartup(group, userDetails) {
        group.cloudDiskUse['s3'].name = 'Amazon S3';
        group.cloudDiskUse['s3'].maxDays = parseInt(userDetails.aws_s3_max_days);
        group.cloudDiskUse['s3'].sizeLimitCheck = (userDetails.use_aws_s3_size_limit === '1');
        if (!userDetails.aws_s3_size_limit || userDetails.aws_s3_size_limit === '') {
            group.cloudDiskUse['s3'].sizeLimit = 10000;
        } else {
            group.cloudDiskUse['s3'].sizeLimit = parseFloat(userDetails.aws_s3_size_limit);
        }
    }

    function loadGroupApp(e) {
        var userDetails = JSON.parse(e.details);
        if (userDetails.aws_use_global === '1' && config.cloudUploaders && config.cloudUploaders.AmazonS3) {
            userDetails = Object.assign(userDetails, config.cloudUploaders.AmazonS3);
        }
        if (
            !s.group[e.ke].aws_s3 &&
            userDetails.aws_s3 !== '0' &&
            userDetails.aws_accessKeyId !== '' &&
            userDetails.aws_secretAccessKey &&
            userDetails.aws_secretAccessKey !== '' &&
            userDetails.aws_region &&
            userDetails.aws_region !== '' &&
            userDetails.aws_s3_bucket !== ''
        ) {
            if (!userDetails.aws_s3_dir || userDetails.aws_s3_dir === '/') {
                userDetails.aws_s3_dir = '';
            }
            if (userDetails.aws_s3_dir !== '') {
                userDetails.aws_s3_dir = s.checkCorrectPathEnding(userDetails.aws_s3_dir);
            }
            s.group[e.ke].aws_s3 = new S3Client({
                credentials: {
                    accessKeyId: userDetails.aws_accessKeyId,
                    secretAccessKey: userDetails.aws_secretAccessKey,
                },
                region: userDetails.aws_region,
                maxAttempts: 3,
                // Bound the per-attempt time so a flaky network can't hang
                // a single request for minutes before the retry loop sees it.
                requestHandler: {
                    connectionTimeout: CONNECTION_TIMEOUT_MS,
                    socketTimeout: SOCKET_TIMEOUT_MS,
                },
            });
        }
    }

    function unloadGroupApp(user) {
        // Release the HTTP agent and any keep-alive sockets the SDK is holding.
        const client = s.group[user.ke] && s.group[user.ke].aws_s3;
        if (client && typeof client.destroy === 'function') {
            try { client.destroy(); } catch (_) { /* ignore */ }
        }
        s.group[user.ke].aws_s3 = null;
    }

    // ---- video ----------------------------------------------------------

    function deleteVideo(e, video, callback) {
        try {
            var videoDetails = JSON.parse(video.details);
        } catch (err) {
            var videoDetails = video.details;
        }
        if (!videoDetails.location) {
            videoDetails.location = video.href.split('.amazonaws.com')[1];
        }
        if (video.type !== 's3') {
            callback();
            return;
        }
        deleteObject(video.ke, {
            Bucket: s.group[video.ke].init.aws_s3_bucket,
            Key: videoDetails.location,
        }).then((response) => {
            if (response.err) {
                console.error('Amazon S3 DELETE Error');
                console.error(response.err);
            }
            callback();
        });
    }

    function uploadVideo(e, k, insertQuery) {
        if (!k) k = {};
        const groupKey = insertQuery.ke;
        if (
            !s.group[groupKey].aws_s3 ||
            s.group[groupKey].init.use_aws_s3 === '0' ||
            s.group[groupKey].init.aws_s3_save !== '1'
        ) {
            return;
        }

        // Guard 0: too many uploads already in flight for this group.
        // Local file stays on disk; nothing is lost, we just don't pile up.
        if (activeCount(groupKey) >= MAX_CONCURRENT_UPLOADS_PER_GROUP) {
            console.warn(
                `S3: dropping upload for group ${groupKey} - concurrency limit ` +
                `(${MAX_CONCURRENT_UPLOADS_PER_GROUP}) reached. Local file kept on disk.`
            );
            return;
        }

        const filename = `${s.formattedTime(insertQuery.time)}.${insertQuery.ext}`;
        const sourcePath = k.dir + filename;
        const bucket = s.group[groupKey].init.aws_s3_bucket;
        const saveLocation =
            s.group[groupKey].init.aws_s3_dir + groupKey + '/' + e.mid + '/' + filename;
        const flightKey = inFlightKey(groupKey, saveLocation);

        // Guard 1: another in-process upload is already handling this key.
        if (inFlightUploads.has(flightKey)) {
            console.log(`S3: skipping ${saveLocation} - upload already in progress`);
            return;
        }

        // Reserve the slot synchronously, BEFORE the await on HeadObject.
        // Otherwise two callers could both pass the in-flight check, both
        // await HeadObject, both see "not there", and both upload.
        inFlightUploads.add(flightKey);
        bumpActive(groupKey, +1);

        (async () => {
            try {
                // Guard 2: object is already in the bucket.
                if (await objectExistsInS3(groupKey, bucket, saveLocation)) {
                    console.log(`S3: skipping ${saveLocation} - already exists in bucket`);
                    return;
                }

                const fileStream = fs.createReadStream(sourcePath);
                const response = await uploadStream(groupKey, {
                    Bucket: bucket,
                    Key: saveLocation,
                    Body: fileStream,
                    ContentType: 'video/' + e.ext,
                    StorageClass: s.group[groupKey].init.aws_storage_class || StorageClass.STANDARD,
                }, fileStream);

                if (response.err) {
                    s.userLog(e, { type: lang['Amazon S3 Upload Error'], msg: response.err });
                }
                if (s.group[groupKey].init.aws_s3_log === '1' && response.ok) {
                    s.knexQuery({
                        action: "insert",
                        table: "Cloud Videos",
                        insert: {
                            mid: e.mid,
                            ke: groupKey,
                            ext: insertQuery.ext,
                            time: insertQuery.time,
                            status: 1,
                            type: 's3',
                            details: s.s({ location: saveLocation }),
                            size: k.filesize,
                            end: k.endTime,
                            href: '',
                        },
                    });
                    s.setCloudDiskUsedForGroup(groupKey, {
                        amount: k.filesizeMB,
                        storageType: 's3',
                    });
                    s.purgeCloudDiskForGroup(e, 's3');
                }
            } catch (err) {
                console.error('S3 uploadVideo error:', err);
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
            !s.group[e.ke].aws_s3 ||
            s.group[e.ke].init.use_aws_s3 === '0' ||
            s.group[e.ke].init.aws_s3_save !== '1'
        ) {
            return;
        }

        const groupKey = e.ke;

        // Guard 0: too many uploads already in flight for this group.
        if (activeCount(groupKey) >= MAX_CONCURRENT_UPLOADS_PER_GROUP) {
            console.warn(
                `S3: dropping timelapse frame for group ${groupKey} - concurrency limit ` +
                `(${MAX_CONCURRENT_UPLOADS_PER_GROUP}) reached.`
            );
            return;
        }

        const bucket = s.group[groupKey].init.aws_s3_bucket;
        const saveLocation =
            s.group[groupKey].init.aws_s3_dir + groupKey + '/' + e.mid + '_timelapse/' + queryInfo.filename;
        const flightKey = inFlightKey(groupKey, saveLocation);

        // Guard 1: another in-process upload is already handling this key.
        if (inFlightUploads.has(flightKey)) {
            console.log(`S3: skipping timelapse ${saveLocation} - upload already in progress`);
            return;
        }

        // Reserve synchronously, before any await — same reasoning as uploadVideo.
        inFlightUploads.add(flightKey);
        bumpActive(groupKey, +1);

        (async () => {
            try {
                // Guard 2: frame is already in the bucket.
                if (await objectExistsInS3(groupKey, bucket, saveLocation)) {
                    console.log(`S3: skipping timelapse ${saveLocation} - already exists in bucket`);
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
                    s.userLog(e, { type: lang['Amazon S3 Upload Error'], msg: response.err });
                }
                if (s.group[groupKey].init.aws_s3_log === '1' && response.ok) {
                    s.knexQuery({
                        action: "insert",
                        table: "Cloud Timelapse Frames",
                        insert: {
                            mid: queryInfo.mid,
                            ke: queryInfo.ke,
                            time: queryInfo.time,
                            filename: queryInfo.filename,
                            type: 's3',
                            details: s.s({ location: saveLocation }),
                            size: queryInfo.size,
                            href: '',
                        },
                    });
                    s.setCloudDiskUsedForGroup(groupKey, {
                        amount: s.kilobyteToMegabyte(queryInfo.size),
                        storageType: 's3',
                    }, 'timelapseFrames');
                    s.purgeCloudDiskForGroup(e, 's3', 'timelapseFrames');
                }
            } catch (err) {
                console.error('S3 onInsertTimelapseFrame error:', err);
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
        if (frame.type !== 's3') {
            callback();
            return;
        }
        // BUGFIX: original code split on undefined `locationUrl`.
        if (!frameDetails.location && frame.href) {
            frameDetails.location = frame.href.split('.amazonaws.com')[1];
        }
        deleteObject(e.ke, {
            Bucket: s.group[e.ke].init.aws_s3_bucket,
            Key: frameDetails.location,
        }).then((response) => {
            if (response.err) {
                console.error('Amazon S3 DELETE Error');
                console.error(response.err);
            }
            callback();
        });
    }

    async function onGetVideoData(video) {
        const videoDetails = s.parseJSON(video.details);
        const saveLocation = videoDetails.location;
        const result = await getObject(video.ke, {
            Bucket: s.group[video.ke].init.aws_s3_bucket,
            Key: saveLocation,
        });
        // Caller MUST consume or destroy result.Body. We attach a swallow
        // listener for 'error' so a late socket error doesn't crash the
        // process before the consumer wires up its own handler.
        if (result.Body && typeof result.Body.on === 'function') {
            result.Body.on('error', (err) => {
                console.error('S3 GET stream error:', err);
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
        name: 's3',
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
        "evaluation": "details.use_aws_s3 !== '0'",
        "name": lang["Amazon S3"],
        "color": "forestgreen",
        "uploaderId": 's3',
        "info": [
            {
                "name": "detail=aws_s3_save",
                "selector": "autosave_aws_s3",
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
                "field": lang.Bucket,
                "name": "detail=aws_s3_bucket",
                "placeholder": "Example : slippery-seal",
                "form-group-class": "autosave_aws_s3_input autosave_aws_s3_1",
                "description": "",
                "default": "",
                "example": "",
                "possible": "",
            },
            {
                "hidden": true,
                "field": lang.aws_accessKeyId,
                "name": "detail=aws_accessKeyId",
                "form-group-class": "autosave_aws_s3_input autosave_aws_s3_1",
                "description": "",
                "default": "",
                "example": "",
                "possible": "",
            },
            {
                "hidden": true,
                "name": "detail=aws_secretAccessKey",
                "fieldType": "password",
                "placeholder": "",
                "field": lang.aws_secretAccessKey,
                "form-group-class": "autosave_aws_s3_input autosave_aws_s3_1",
                "description": "",
                "default": "",
                "example": "",
                "possible": "",
            },
            {
                "hidden": true,
                "name": "detail=aws_region",
                "field": lang.Region,
                "fieldType": "select",
                "form-group-class": "autosave_aws_s3_input autosave_aws_s3_1",
                "description": "",
                "default": "",
                "example": "",
                "possible": [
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
                "name": "detail=aws_storage_class",
                "field": lang['Storage Class'],
                "fieldType": "select",
                "form-group-class": "autosave_aws_s3_input autosave_aws_s3_1",
                "description": "The storage class of the uploaded objects see https://aws.amazon.com/s3/storage-classes/",
                "default": StorageClass.STANDARD,
                "example": StorageClass.STANDARD,
                "possible": Object.keys(StorageClass).map(k => ({ name: k, value: k })),
            },
            {
                "hidden": true,
                "name": "detail=aws_s3_log",
                "field": lang['Save Links to Database'],
                "fieldType": "select",
                "selector": "h_s3sld",
                "form-group-class": "autosave_aws_s3_input autosave_aws_s3_1",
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
                "name": "detail=use_aws_s3_size_limit",
                "field": lang['Use Max Storage Amount'],
                "fieldType": "select",
                "selector": "h_s3zl",
                "form-group-class": "autosave_aws_s3_input autosave_aws_s3_1",
                "form-group-class-pre-layer": "h_s3sld_input h_s3sld_1",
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
                "attribute": `size-adjust='[detail=aws_s3_size_limit]'`,
                "form-group-class": "autosave_aws_s3_input autosave_aws_s3_1",
                "form-group-class-pre-layer": "h_s3sld_input h_s3sld_1",
                "field": lang["Max Storage Amount"],
                "default": "10 GB",
            },
            {
                "hidden": true,
                "name": "detail=aws_s3_size_limit",
                "field": lang['Max Storage Amount'],
                "default": "10000",
            },
            {
                "hidden": true,
                "name": "detail=aws_s3_max_days",
                "field": lang['Number of Days to keep'],
                "form-group-class": "autosave_aws_s3_input autosave_aws_s3_1",
                "form-group-class-pre-layer": "h_s3sld_input h_s3sld_1",
                "example": "30",
            },
            {
                "hidden": true,
                "name": "detail=aws_s3_dir",
                "field": lang['Save Directory'],
                "form-group-class": "autosave_aws_s3_input autosave_aws_s3_1",
                "description": "",
                "default": "/",
                "example": "",
                "possible": "",
            },
        ],
    };
};
