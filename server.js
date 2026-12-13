// YouTube Queue — จอทีวีเล่นเพลง + มือถือสแกน QR เพื่อเพิ่มเพลง
const path = require('path');
const http = require('http');
const os = require('os');
const crypto = require('crypto');
const express = require('express');
const { Server } = require('socket.io');
const yts = require('yt-search');
const QRCode = require('qrcode');

const PORT = Number(process.env.PORT) || 3000;
const MAX_PER_USER = Number(process.env.MAX_PER_USER) || 3;       // เพลงสูงสุดต่อคนในคิว
const PUBLIC_URL = (process.env.PUBLIC_URL || '').replace(/\/+$/, ''); // เช่น https://my-queue.onrender.com

const app = express();
const server = http.createServer(app);
const io = new Server(server);

app.set('trust proxy', true);
app.use(express.static(path.join(__dirname, 'public'), { index: false }));

app.get('/', (req, res) => res.redirect('/tv'));
app.get('/tv', (req, res) => res.sendFile(path.join(__dirname, 'public', 'tv.html')));
app.get('/r/:room', (req, res) => res.sendFile(path.join(__dirname, 'public', 'remote.html')));

// ---------- helpers ----------
function lanIP() {
  for (const list of Object.values(os.networkInterfaces())) {
    for (const n of list || []) if (n.family === 'IPv4' && !n.internal) return n.address;
  }
  return 'localhost';
}

function baseUrl(req) {
  if (PUBLIC_URL) return PUBLIC_URL;
  const proto = String(req.headers['x-forwarded-proto'] || req.protocol || 'http').split(',')[0].trim();
  let host = String(req.headers['x-forwarded-host'] || req.headers.host || `localhost:${PORT}`).split(',')[0].trim();
  // ถ้าเปิดจอทีวีด้วย localhost ให้ QR ชี้ไปที่ IP ในวง Wi-Fi แทน มือถือจะได้เข้าได้
  if (/^(localhost|127\.0\.0\.1|\[::1\])(:|$)/i.test(host)) host = `${lanIP()}:${PORT}`;
  return `${proto}://${host}`;
}

const cleanRoom = (s) => String(s || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 8);
const tag = (clientId) => crypto.createHash('sha256').update(String(clientId)).digest('hex').slice(0, 12);
const thumb = (id) => `https://i.ytimg.com/vi/${id}/mqdefault.jpg`;

function parseVideoId(input) {
  const s = String(input || '').trim();
  if (/^[\w-]{11}$/.test(s)) return s;
  const m = s.match(/(?:[?&]v=|youtu\.be\/|\/shorts\/|\/embed\/|\/live\/|\/v\/)([\w-]{11})/);
  return m ? m[1] : null;
}

const mapVideo = (v) => ({
  videoId: v.videoId,
  title: v.title || '',
  channel: (v.author && v.author.name) || '',
  duration: v.timestamp || '',
  seconds: v.seconds || 0,
  thumb: thumb(v.videoId),
});

async function videoInfo(id) {
  try {
    const v = await yts({ videoId: id });
    if (v && v.title) return mapVideo({ ...v, videoId: id });
  } catch (e) { /* fall through */ }
  try {
    const r = await fetch(`https://www.youtube.com/oembed?format=json&url=${encodeURIComponent('https://www.youtube.com/watch?v=' + id)}`);
    if (r.ok) {
      const j = await r.json();
      return { videoId: id, title: j.title, channel: j.author_name || '', duration: '', seconds: 0, thumb: thumb(id) };
    }
  } catch (e) { /* fall through */ }
  return { videoId: id, title: `YouTube ${id}`, channel: '', duration: '', seconds: 0, thumb: thumb(id) };
}

// ---------- HTTP API ----------
app.get('/api/qr', async (req, res) => {
  const room = cleanRoom(req.query.room);
  if (!room) return res.status(400).json({ error: 'no room' });
  const url = `${baseUrl(req)}/r/${room}`;
  try {
    const svg = await QRCode.toString(url, { type: 'svg', margin: 1, errorCorrectionLevel: 'M' });
    res.json({ url, svg });
  } catch (e) {
    res.status(500).json({ error: 'qr failed' });
  }
});

app.get('/api/search', async (req, res) => {
  const q = String(req.query.q || '').trim().slice(0, 100);
  if (!q) return res.json([]);
  try {
    const r = await yts(q);
    res.json((r.videos || []).slice(0, 15).map(mapVideo));
  } catch (e) {
    console.error('search error:', e.message);
    res.status(502).json({ error: 'ค้นหาไม่สำเร็จ ลองวางลิงก์ YouTube แทน' });
  }
});

// ---------- Rooms ----------
const rooms = new Map();

function getRoom(code) {
  let r = rooms.get(code);
  if (!r) {
    r = { code, queue: [], current: null, progress: { t: 0, d: 0, paused: false, at: Date.now() },
          tvs: new Set(), remotes: new Map(), last: Date.now() };
    rooms.set(code, r);
  }
  r.last = Date.now();
  return r;
}

const pub = (it) => it && ({
  id: it.id, videoId: it.videoId, title: it.title, channel: it.channel, duration: it.duration,
  seconds: it.seconds, thumb: it.thumb, by: it.by, owner: tag(it.clientId),
});

const stateOf = (r) => ({
  current: pub(r.current),
  queue: r.queue.map(pub),
  progress: r.progress,
  online: new Set(r.remotes.values()).size,
  tvs: r.tvs.size,
  maxPerUser: MAX_PER_USER,
});

const broadcast = (r) => io.to(r.code).emit('state', stateOf(r));

function advance(r) {
  r.current = r.queue.shift() || null;
  r.progress = { t: 0, d: (r.current && r.current.seconds) || 0, paused: false, at: Date.now() };
  broadcast(r);
}

// ---------- Realtime ----------
io.on('connection', (socket) => {
  let room = null, role = 'remote', clientId = socket.id, name = '';

  socket.on('join', (p = {}) => {
    const code = cleanRoom(p.room);
    if (!code) return;
    room = getRoom(code);
    role = p.role === 'tv' ? 'tv' : 'remote';
    clientId = String(p.clientId || socket.id).slice(0, 64);
    name = String(p.name || '').trim().slice(0, 24);
    socket.join(code);
    if (role === 'tv') room.tvs.add(socket.id); else room.remotes.set(socket.id, clientId);
    socket.emit('me', { tag: tag(clientId) });
    broadcast(room);
  });

  socket.on('setName', (n) => { name = String(n || '').trim().slice(0, 24); });

  socket.on('add', async (p = {}, ack) => {
    ack = typeof ack === 'function' ? ack : () => {};
    if (!room) return ack({ error: 'ยังไม่ได้เชื่อมต่อห้อง' });
    const id = parseVideoId(p.videoId || p.url);
    if (!id) return ack({ error: 'ลิงก์ YouTube ไม่ถูกต้อง' });

    const check = () => {
      if (role !== 'tv' && room.queue.filter((x) => x.clientId === clientId).length >= MAX_PER_USER)
        return `ใส่ได้สูงสุด ${MAX_PER_USER} เพลงต่อคน รอเพลงของคุณเล่นก่อนนะ`;
      if ((room.current && room.current.videoId === id) || room.queue.some((x) => x.videoId === id))
        return 'เพลงนี้อยู่ในคิวแล้ว';
      return null;
    };
    let err = check();
    if (err) return ack({ error: err });

    const info = await videoInfo(id);
    err = check(); // เช็กซ้ำ เผื่อมีคนกดพร้อมกัน
    if (err) return ack({ error: err });

    const item = { ...info, id: crypto.randomUUID(), clientId, by: name || 'ไม่ระบุชื่อ', addedAt: Date.now() };
    room.queue.push(item);
    room.last = Date.now();
    if (!room.current) advance(room); else broadcast(room);
    ack({ ok: true, item: pub(item) });
  });

  socket.on('remove', (itemId) => {
    if (!room) return;
    const i = room.queue.findIndex((x) => x.id === itemId);
    if (i < 0) return;
    if (role === 'tv' || room.queue[i].clientId === clientId) { room.queue.splice(i, 1); broadcast(room); }
  });

  socket.on('moveTop', (itemId) => {
    if (!room || role !== 'tv') return;
    const i = room.queue.findIndex((x) => x.id === itemId);
    if (i > 0) { room.queue.unshift(room.queue.splice(i, 1)[0]); broadcast(room); }
  });

  socket.on('skip', () => {
    if (!room || !room.current) return;
    if (role === 'tv' || room.current.clientId === clientId) advance(room);
  });

  socket.on('ended', (itemId) => {
    if (room && room.current && room.current.id === itemId) advance(room);
  });

  socket.on('progress', (p = {}) => {
    if (!room || role !== 'tv' || !room.current || p.itemId !== room.current.id) return;
    room.progress = { t: +p.t || 0, d: +p.d || 0, paused: !!p.paused, at: Date.now() };
    socket.to(room.code).volatile.emit('progress', { itemId: p.itemId, ...room.progress });
  });

  socket.on('disconnect', () => {
    if (!room) return;
    room.tvs.delete(socket.id);
    room.remotes.delete(socket.id);
    room.last = Date.now();
    broadcast(room);
  });
});

// ลบห้องที่ว่างนานเกิน 6 ชั่วโมง
setInterval(() => {
  for (const [k, r] of rooms)
    if (!r.tvs.size && !r.remotes.size && Date.now() - r.last > 6 * 3600e3) rooms.delete(k);
}, 3600e3).unref();

server.listen(PORT, () => {
  console.log('\n🎵  YouTube Queue พร้อมแล้ว');
  console.log(`   จอทีวี (เครื่องนี้):     http://localhost:${PORT}/tv`);
  console.log(`   จอทีวี (ในวง Wi-Fi):     http://${lanIP()}:${PORT}/tv`);
  if (PUBLIC_URL) console.log(`   ลิงก์สาธารณะ:          ${PUBLIC_URL}/tv`);
  console.log('');
});
