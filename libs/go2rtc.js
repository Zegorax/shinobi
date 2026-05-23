const http = require('http')
const fs = require('fs')
const { exec } = require('child_process')

// Distros supported by the INSTALL/go2rtc.sh script
const SUPPORTED_DISTROS = ['debian', 'ubuntu', 'linuxmint', 'raspbian', 'rocky', 'almalinux', 'rhel', 'centos', 'fedora']

function getLinuxDistro() {
    try {
        const osRelease = fs.readFileSync('/etc/os-release', 'utf8')
        const getId = (key) => {
            const match = osRelease.match(new RegExp(`^${key}=(.*)$`, 'm'))
            return match ? match[1].replace(/"/g, '').toLowerCase().trim() : ''
        }
        const id = getId('ID')
        const idLike = getId('ID_LIKE')
        // Return the first supported distro found in ID or ID_LIKE
        for (const distro of SUPPORTED_DISTROS) {
            if (id === distro || id.includes(distro)) return distro
            if (idLike.split(/\s+/).includes(distro)) return distro
        }
        return null
    } catch(e) {
        return null
    }
}

module.exports = function(s, config, lang) {
    if (!config.go2rtc || !config.go2rtc.enabled) return

    // OS check — only proceed on supported Linux distros
    const distro = getLinuxDistro()
    if (!distro) {
        s.systemLog('go2rtc: Unsupported OS. Two-way audio via go2rtc is only available on Debian, Ubuntu, Rocky Linux, and AlmaLinux. Feature disabled.')
        return
    }

    function go2rtcRequest(method, path, callback) {
        const req = http.request({
            hostname: config.go2rtc.host,
            port: config.go2rtc.port,
            path: path,
            method: method,
        }, function(res) {
            let data = ''
            res.on('data', function(c) { data += c })
            res.on('end', function() { if (callback) callback(null, data) })
        })
        req.on('error', function(err) { if (callback) callback(err) })
        req.end()
    }

    function streamName(monitorConfig) {
        return 'shinobi_' + monitorConfig.ke + '_' + monitorConfig.mid
    }

    // Probe go2rtc; if unreachable try systemctl start, then probe again
    function ensureGo2rtcRunning(callback) {
        go2rtcRequest('GET', '/api/streams', function(err) {
            if (!err) {
                callback(null)
                return
            }
            s.systemLog('go2rtc: Not reachable on ' + config.go2rtc.host + ':' + config.go2rtc.port + '. Attempting to start via systemctl...')
            exec('systemctl start go2rtc', function(startErr) {
                if (startErr) {
                    callback(new Error('systemctl start go2rtc failed: ' + startErr.message))
                    return
                }
                // Give the service a moment to come up
                setTimeout(function() {
                    go2rtcRequest('GET', '/api/streams', function(err2) {
                        if (err2) {
                            callback(new Error('go2rtc did not respond after start attempt. Run INSTALL/go2rtc.sh to install it.'))
                        } else {
                            s.systemLog('go2rtc: Service started successfully.')
                            callback(null)
                        }
                    })
                }, 2500)
            })
        })
    }

    // Run the check once on module load
    ensureGo2rtcRunning(function(err) {
        if (err) {
            s.systemLog('go2rtc: ' + err.message + ' Two-way audio will not function until go2rtc is running.')
        } else {
            s.systemLog('go2rtc: Ready on ' + config.go2rtc.host + ':' + config.go2rtc.port)
        }
    })

    s.onMonitorStart(function(monitorConfig) {
        if (!monitorConfig.details || monitorConfig.details.two_way_audio !== '1') return
        const url = monitorConfig.details.two_way_audio_url || s.buildMonitorUrl(monitorConfig)
        if (!url) return
        const name = streamName(monitorConfig)
        go2rtcRequest('PUT', '/api/streams?name=' + encodeURIComponent(name) + '&src=' + encodeURIComponent(url), function(err) {
            if (err) {
                s.systemLog('go2rtc: Failed to register stream ' + name + ': ' + err.message)
            } else {
                s.systemLog('go2rtc: Stream registered: ' + name)
            }
        })
    })

    s.onMonitorStop(function(monitorConfig) {
        if (!monitorConfig.details || monitorConfig.details.two_way_audio !== '1') return
        go2rtcRequest('DELETE', '/api/streams?name=' + encodeURIComponent(streamName(monitorConfig)))
    })
}
