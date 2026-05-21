const bson = require('bson')
const { createWebSocketServer } = require('../basic/websocketTools.js')
module.exports = async (s,app,config,lang) => {
    const {
        sendMessage,
    } = require('./utilsFailover.js')(s,app,config,lang)
    const senderConnections = {}
    const recieverConnections = {}
    const gracefulExitRequested = {}
    const reconnectTimeouts = {}
    const theWebSocketForFailovers = createWebSocketServer()
    function setClientKillTimerIfNotAuthenticatedInTime(client){
        client.killTimer = setTimeout(function(){
            client.terminate()
        },10000)
    }
    function clearKillTimer(client){
        clearTimeout(client.killTimer)
    }

    // sending data START>
    function runOnFailoverConnections(callback){
        for(host in senderConnections){
            const serverConnection = senderConnections[host]
            callback(host, serverConnection)
        }
    }
    function getFailoverConnection(host){
        return senderConnections[host]
    }
    function closeFailoverConnection(host){
        if(senderConnections[host]){
            return new Promise(function(resolve){
                try{
                    sendMessage(senderConnections[host],{ f: 'exit' })
                    senderConnections[host].onclose = (event) => {
                        delete(senderConnections[host])
                        resolve()
                    }
                    senderConnections[host].terminate()
                }catch(err){
                    s.debugLog(err)
                    resolve()
                }
            })
        }
    }
    async function connectFailoverServers(connectionList = {}){
        for(host in senderConnections){
            await closeFailoverConnection(host)
        }
        for(host in connectionList){
            console.log('Attempting to Connect to Failover Server : ',host)
            const key = connectionList[host];
            connectToFailover({ host, key })
        }
    }
    function connectToFailover({ host, key }){
        const hostToFailover = `${host}ToFailover`
        const clientConnection = createWebSocketClient(hostToFailover)
        function reconnectOnFailure(){
            s.debugLog('senderConnections, FailoverToFailover Connection Failed, Trying again...', host)
            try{
                senderConnections[host].terminate()
            }catch(err){}
            delete(senderConnections[host])
            clearTimeout(reconnectTimeouts[host])
            reconnectTimeouts[host] = setTimeout(function(){
                connectToFailover({ host, key })
            },10000)
        }
        clientConnection.onclose = reconnectOnFailure
        clientConnection.on('open', () => {
            s.debugLog('senderConnections, Connected to Failover, Attempting Authentication... ', host)
            sendMessage(clientConnection, { key })
        })
        clientConnection.on('error', (data) => {
            s.debugLog('Failover Connection Error : ', data)
        })
        clientConnection.on('message', async (message) => {
            const data = bson.deserialize(Buffer.from(message))
            switch(data.f){
                case'init':
                    s.debugLog('senderConnections, Initializing FailoverToFailover at ', host)
                    sendMessage(clientConnection, { f: 'init_complete' })
                    s.debugLog('senderConnections, Initialized FailoverToFailover at ', host)
                break;
                case'toldToNotFailoverOnPeerConnectKey':
                    s.runExtensionsForArrayAwaited('failoverToldToStopOnPeerConnectKey', null, [data.peerConnectKey])
                break;
            }
        })
        senderConnections[host] = clientConnection
    }
    // sending data END>

    // recieving data START>
    theWebSocketForFailovers.on('connection',(client, req) => {
        const ip = req.socket.remoteAddress;
        client._ipAddress = ip;
        // client.send(someDataToSendAsStringOrBinary)
        setClientKillTimerIfNotAuthenticatedInTime(client)
        function onAuthenticate(data){
            const { key } = bson.deserialize(Buffer.from(data))
            clearKillTimer(client)
            client.removeListener('message', onAuthenticate);
            if(Object.keys(config.failoverConnectionKeys).includes(key)){
                console.log('Authenticated as FailoverToFailover')
                client.on('message', onAuthenticatedData)
                client.on('close', onAuthenticatedExit)
                sendMessage(client, { f: 'init' })
                console.log('Initializing FailoverToFailover')
                recieverConnections[ip] = client;
            }else{
                console.log('Failed Authentication FailoverToFailover')
                client.terminate()
            }
        }
        async function onAuthenticatedExit(){

        }
        async function onAuthenticatedData(message){
            const data = bson.deserialize(Buffer.from(message))
            switch(data.f){
                case'exit':
                    console.log('FailoverToFailover : Requested Graceful Exit ')
                    gracefulExitRequested[peerConnectKey] = true
                break;
                case'init_complete':
                    console.log('Initialized FailoverToFailover')
                break;
                default:
                    console.log(`No FailoverToFailover Handler!`)
                    console.log(`here's what we got :`)
                    console.log(data)
                break;
            }
        }
        client.on('message', onAuthenticate)
        client.on('close', () => {
            if(gracefulExitRequested[peerConnectKey]){
                console.log('FailoverToFailover : Gracefully Disconnected ', peerConnectKey)
            }else{
                console.log('FailoverToFailover : Lost Connection for ', peerConnectKey)
            }
            clearTimeout(client.killTimer)
            client.removeAllListeners()
        })
        normalServerConnections[peerConnectKey] = client
    })
    // recieving data END>

    s.onHttpRequestUpgrade('/failoverToFailover',(request, socket, head) => {
        theWebSocketForFailovers.handleUpgrade(request, socket, head, function done(ws) {
            theWebSocketForFailovers.emit('connection', ws, request)
        })
    })
    ////// SYSTEM EXTENSION //////
    s.createExtension('failoverToldToStopOnPeerConnectKey')
    // [0] peerConnectKey

    //////////////////////////////
    return {
        connectFailoverServers
    }
}
