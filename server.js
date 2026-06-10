const express = require('express');
const http = require('http');
const socketIO = require('socket.io');

const app = express();
const server = http.createServer(app);
const io = socketIO(server, {
  cors: { origin: '*' },
  transports: ['websocket', 'polling'],
  pingTimeout: 20000,
  pingInterval: 10000,
});

app.use(express.static('public'));

// roomId => Map<userId, socketId>
const rooms = new Map();

// socketId => { userId, roomId }
const users = new Map();

io.on('connection', (socket) => {
  console.log('Bağlandı:', socket.id);

  // Client gönderir: { roomId, userId }
  socket.on('join-room', ({ roomId, userId }) => {
    if (!roomId || !userId) {
      return socket.emit('error', 'roomId ve userId zorunludur.');
    }

    // Odayı oluştur yoksa
    if (!rooms.has(roomId)) {
      rooms.set(roomId, new Map());
    }

    const room = rooms.get(roomId);

    // Odadaki mevcut kullanıcıları yeni gelene gönder
    const peers = [...room.keys()];
    socket.emit('room-joined', { roomId, userId, peers });

    // Diğerlerine yeni kullanıcıyı bildir
    socket.to(roomId).emit('user-connected', { userId });

    // Kayıt
    room.set(userId, socket.id);
    users.set(socket.id, { userId, roomId });
    socket.join(roomId);

    console.log(`"${userId}" odaya katıldı: "${roomId}" (${room.size} kişi)`);
  });

  // ICE Candidate
  // { roomId, targetUserId?, candidate }
  socket.on('ice-candidate', ({ roomId, targetUserId, candidate }) => {
    const sender = users.get(socket.id);
    if (!sender) return;

    if (targetUserId) {
      const targetSocketId = rooms.get(roomId)?.get(targetUserId);
      if (targetSocketId) {
        io.to(targetSocketId).emit('ice-candidate', {
          fromUserId: sender.userId,
          candidate,
        });
      }
    } else {
      socket.to(roomId).emit('ice-candidate', {
        fromUserId: sender.userId,
        candidate,
      });
    }
  });

  // SDP Offer
  // { roomId, targetUserId?, offer }
  socket.on('sdp-offer', ({ roomId, targetUserId, offer }) => {
    const sender = users.get(socket.id);
    if (!sender) return;

    if (targetUserId) {
      const targetSocketId = rooms.get(roomId)?.get(targetUserId);
      if (targetSocketId) {
        io.to(targetSocketId).emit('sdp-offer', {
          fromUserId: sender.userId,
          offer,
        });
      }
    } else {
      socket.to(roomId).emit('sdp-offer', {
        fromUserId: sender.userId,
        offer,
      });
    }
  });

  // SDP Answer
  // { roomId, targetUserId?, answer }
  socket.on('sdp-answer', ({ roomId, targetUserId, answer }) => {
    const sender = users.get(socket.id);
    if (!sender) return;

    if (targetUserId) {
      const targetSocketId = rooms.get(roomId)?.get(targetUserId);
      if (targetSocketId) {
        io.to(targetSocketId).emit('sdp-answer', {
          fromUserId: sender.userId,
          answer,
        });
      }
    } else {
      socket.to(roomId).emit('sdp-answer', {
        fromUserId: sender.userId,
        answer,
      });
    }
  });

  // Odadan ayrıl
  socket.on('leave-room', () => {
    leaveRoom(socket);
  });

  // Bağlantı kesildi
  socket.on('disconnect', () => {
    leaveRoom(socket);
    console.log('Ayrıldı:', socket.id);
  });
});

function leaveRoom(socket) {
  const info = users.get(socket.id);
  if (!info) return;

  const { userId, roomId } = info;
  const room = rooms.get(roomId);

  if (room) {
    room.delete(userId);
    socket.to(roomId).emit('user-disconnected', { userId });
    socket.leave(roomId);

    if (room.size === 0) {
      rooms.delete(roomId);
      console.log(`Oda silindi (boş): "${roomId}"`);
    }
  }

  users.delete(socket.id);
}

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`Sunucu ${PORT} portunda çalışıyor.`);
});
