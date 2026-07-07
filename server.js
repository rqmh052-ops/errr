// =====================================================================
// سيرفر سلندرينا — Signaling Server (Socket.io)
// =====================================================================
// الوظيفة الوحيدة لهذا السيرفر: إدارة الغرف (إنشاء/دخول/قائمة) وتمرير
// رسائل WebRTC signaling (offer/answer/ice) بين اللاعبين في نفس الغرفة.
// السيرفر نفسه لا يرى ولا يلمس الصوت أو بيانات اللعب (الموضع، الحركة) —
// دي بتتبادل مباشرة بين اللاعبين عبر WebRTC (peer-to-peer) بعد ما
// الاتصال يتأسس. السيرفر مجرد "بريد" بيوصّل رسائل التفاوض الأولية بس.
//
// متوافق 100% مع البروتوكول المستخدم في ملف اللعبة (قسم Online System):
//   Client → Server: create-room, join-room, webrtc-offer, webrtc-answer, webrtc-ice
//   Server → Client: room-list, room-joined, player-joined, player-left,
//                     webrtc-offer, webrtc-answer, webrtc-ice, error
// =====================================================================

const http = require('http');
const { Server } = require('socket.io');

const PORT = process.env.PORT || 3000;

// حد أقصى للاعبين في الغرفة الواحدة — من ناحية السيرفر نفسه، مش بس
// من ناحية الكلاينت (CLIENT_MAX_PEERS في كود اللعبة = 7 اتصالات + أنت
// نفسك = 8 لاعبين كحد عملي لمعمارية full-mesh). التحقق هنا هو المصدر
// الموثوق فعلياً؛ فحص الكلاينت مجرد حماية إضافية للجهاز نفسه.
const MAX_PLAYERS_PER_ROOM = 8;

// كل غرفة قديمة تتنضف تلقائياً لو فضلت فاضية لمدة طويلة (احتياط إضافي
// في حالة نادرة جداً كانت الغرفة اتبنت وكل اللاعبين خرجوا بطريقة ما من
// غير ما يبعتوا disconnect نظيف)
const EMPTY_ROOM_TTL_MS = 5 * 60 * 1000; // 5 دقائق

// =====================================================================
// الحالة داخل الذاكرة (in-memory) — كافية جداً لسيرفر signaling بسيط؛
// مفيش داعي لقاعدة بيانات هنا لأن مفيش بيانات محتاج تنجو من إعادة تشغيل
// السيرفر (الغرف مؤقتة بطبيعتها، بتتبني وتتقفل مع كل جلسة لعب)
// =====================================================================
const rooms = new Map();
// rooms: Map<roomId, {
//   id: string,
//   name: string,
//   players: Map<socketId, { name: string }>,
//   emptySince: number | null,
// }>

function roomToPublic(room) {
  return {
    id: room.id,
    name: room.name,
    players: room.players.size,
    max: MAX_PLAYERS_PER_ROOM,
  };
}

function broadcastRoomList(io) {
  const list = Array.from(rooms.values())
    .filter(r => r.players.size > 0) // مفيش داعي نعرض غرف فاضية للانضمام
    .map(roomToPublic);
  io.emit('room-list', list);
}

function playersMapToObject(playersMap) {
  const obj = {};
  for (const [id, p] of playersMap.entries()) obj[id] = { name: p.name };
  return obj;
}

// توليد roomId فريد وقصير — منفصل تماماً عن roomName (الاسم اللي بيظهر
// للاعبين وبيتولد في الكلاينت نفسه عبر genRoomName())
function generateRoomId() {
  return 'r' + Date.now().toString(36) + Math.random().toString(36).slice(2, 8);
}

// تنظيف دوري للغرف الفاضية القديمة جداً (احتياط، راجع التعليق فوق)
function cleanupStaleRooms() {
  const now = Date.now();
  let changed = false;
  for (const [roomId, room] of rooms.entries()) {
    if (room.players.size === 0 && room.emptySince && (now - room.emptySince) > EMPTY_ROOM_TTL_MS) {
      rooms.delete(roomId);
      changed = true;
    }
  }
  return changed;
}

// =====================================================================
// بناء السيرفر
// =====================================================================
const httpServer = http.createServer((req, res) => {
  // نقطة فحص صحة بسيطة — مفيدة لمراقبة الاستضافة (Railway/Render) وللتأكد
  // يدوياً إن السيرفر شغال عبر فتح الرابط في المتصفح
  if (req.url === '/' || req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({
      status: 'ok',
      rooms: rooms.size,
      players: Array.from(rooms.values()).reduce((sum, r) => sum + r.players.size, 0),
    }));
    return;
  }
  res.writeHead(404);
  res.end();
});

const io = new Server(httpServer, {
  cors: {
    origin: '*', // اللعبة مستضافة كملف HTML/على Cloudflare Pages — أي أصل مسموح
    methods: ['GET', 'POST'],
  },
  // نفس الترانسبورت المستخدم في الكلاينت (transports: ['websocket','polling'])
  transports: ['websocket', 'polling'],
});

io.on('connection', (socket) => {
  console.log(`[+] اتصال جديد: ${socket.id}`);

  // ===== إنشاء غرفة =====
  socket.on('create-room', ({ roomName, playerName }) => {
    try {
      const name = (typeof roomName === 'string' && roomName.trim()) ? roomName.trim().slice(0, 40) : 'غرفة بدون اسم';
      const pName = (typeof playerName === 'string' && playerName.trim()) ? playerName.trim().slice(0, 30) : 'لاعب';

      const roomId = generateRoomId();
      const room = {
        id: roomId,
        name,
        players: new Map(),
        emptySince: null,
      };
      room.players.set(socket.id, { name: pName });
      rooms.set(roomId, room);

      socket.join(roomId);
      socket.data.roomId = roomId;

      socket.emit('room-joined', {
        roomId,
        roomName: name,
        players: playersMapToObject(room.players),
      });

      broadcastRoomList(io);
      console.log(`[room] "${name}" (${roomId}) أُنشئت بواسطة ${socket.id}`);
    } catch (err) {
      console.error('[create-room] خطأ:', err.message);
      socket.emit('error', 'تعذّر إنشاء الغرفة');
    }
  });

  // ===== الانضمام لغرفة =====
  socket.on('join-room', ({ roomId, playerName }) => {
    try {
      const room = rooms.get(roomId);
      if (!room) {
        socket.emit('error', 'الغرفة غير موجودة أو أُغلقت');
        return;
      }
      if (room.players.size >= MAX_PLAYERS_PER_ROOM) {
        socket.emit('error', 'الغرفة ممتلئة');
        return;
      }
      // لو اللاعب داخل بالفعل في غرفة تانية — اخرجه منها الأول بشكل نظيف
      if (socket.data.roomId && socket.data.roomId !== roomId) {
        _leaveCurrentRoom(socket);
      }

      const pName = (typeof playerName === 'string' && playerName.trim()) ? playerName.trim().slice(0, 30) : 'لاعب';

      // أرسل قائمة اللاعبين الموجودين *قبل* ما نضيف اللاعب الجديد للغرفة
      // (عشان room-joined يوصله بقائمة الآخرين بس، مش نفسه)
      const existingPlayers = playersMapToObject(room.players);

      room.players.set(socket.id, { name: pName });
      room.emptySince = null;
      socket.join(roomId);
      socket.data.roomId = roomId;

      socket.emit('room-joined', {
        roomId,
        roomName: room.name,
        players: existingPlayers,
      });

      // أبلغ باقي اللاعبين في نفس الغرفة إن لاعب جديد دخل
      socket.to(roomId).emit('player-joined', { id: socket.id, name: pName });

      broadcastRoomList(io);
      console.log(`[room] ${socket.id} (${pName}) انضم لـ "${room.name}" (${roomId})`);
    } catch (err) {
      console.error('[join-room] خطأ:', err.message);
      socket.emit('error', 'تعذّر الانضمام للغرفة');
    }
  });

  // ===== تمرير WebRTC signaling — السيرفر بيمرر الرسالة زي ما هي بدون
  // أي تعديل أو فحص لمحتواها؛ هو مجرد قناة توصيل بين طرفين متصلين
  // بنفس السيرفر، مش طرف في التفاوض نفسه =====
  socket.on('webrtc-offer', ({ to, offer }) => {
    if (!to) return;
    io.to(to).emit('webrtc-offer', { from: socket.id, offer });
  });

  socket.on('webrtc-answer', ({ to, answer }) => {
    if (!to) return;
    io.to(to).emit('webrtc-answer', { from: socket.id, answer });
  });

  socket.on('webrtc-ice', ({ to, candidate }) => {
    if (!to) return;
    io.to(to).emit('webrtc-ice', { from: socket.id, candidate });
  });

  // ===== قطع الاتصال (خروج نظيف أو انقطاع مفاجئ) =====
  socket.on('disconnect', () => {
    _leaveCurrentRoom(socket);
    console.log(`[-] انقطع: ${socket.id}`);
  });

  // ===== دالة داخلية: إخراج اللاعب من غرفته الحالية وإبلاغ الباقيين =====
  function _leaveCurrentRoom(sock) {
    const roomId = sock.data.roomId;
    if (!roomId) return;
    sock.leave(roomId);
    sock.data.roomId = null;

    const room = rooms.get(roomId);
    if (!room) return; // الغرفة أصلاً اتشالت (مثلاً من التنظيف الدوري) — مفيش حد يستقبل player-left

    room.players.delete(sock.id);

    // أبلغ باقي اللاعبين في نفس الغرفة إن هذا اللاعب خرج — الكلاينت
    // بيستخدم ده لقفل اتصال WebRTC المعني وإزالة مجسمه من المشهد
    sock.to(roomId).emit('player-left', { id: sock.id });

    if (room.players.size === 0) {
      room.emptySince = Date.now();
    }

    broadcastRoomList(io);
  }
});

// بث دوري لقائمة الغرف — يضمن تحديث الواجهة حتى لو حدث فيه لاعب اتصاله
// انقطع بطريقة غريبة ولم يُكتشف فوراً، وينظّف الغرف القديمة الفاضية
setInterval(() => {
  const changed = cleanupStaleRooms();
  broadcastRoomList(io);
  if (changed) console.log('[cleanup] تم حذف غرف فاضية قديمة');
}, 30000); // كل 30 ثانية

httpServer.listen(PORT, () => {
  console.log(`✓ سيرفر سلندرينا شغال على المنفذ ${PORT}`);
});
