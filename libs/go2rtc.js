const http = require('http')
module.exports = function(s, config, lang) {
    if (!config.go2rtc || !config.go2rtc.enabled) return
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
