import { Server } from "socket.io"

import https from "https"
import fs from "fs"

const httpsServer = https.createServer({
    key: fs.readFileSync('private-key.txt'),
    cert: fs.readFileSync('public-certificate.txt')
}, (req, res) => {
    const stream = fs.createReadStream("index.html")
    stream.pipe(res)
})

const userIds = new Map()

const socketServer = new Server(httpsServer)

const syncUser = (socket) => socket.emit("user-registered", [...userIds.keys()])

function emitToRoom(event, userId, data) {
    socketServer.to(String(data.recipientId)).emit(event, {...data, senderId: userId})
}

socketServer.on("connection", socket => {

    let _userId = null;

    socket.on("register-user", (userId, cb) => {
        if (!userIds.has(userId)) {
            userIds.set(userId, 'disconnected')
            syncUser(socketServer)
        }
        if (userIds.get(userId) == 'disconnected') {
            userIds.set(userId, 'connected')
            socket.join(String(userId))
            _userId = userId;
            socket.on("offer", data => emitToRoom("offer", _userId, data))
            socket.on("answer", data => emitToRoom("answer", _userId, data))
            socket.on("candidate", data => emitToRoom("candidate", _userId, data))
            socket.on("hangup", data => emitToRoom("hangup", _userId, data))
            cb(true)
        } else {
            cb(false)
        }
    })

    socket.on("sync-user", _ => syncUser(socket))

    socket.on('disconnect', () => {
        if(_userId) userIds.set(_userId, 'disconnected')
    })
})

httpsServer.listen(10001, _ => console.log("server started on 10001"))