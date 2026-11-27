#!/usr/bin/env node
import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import crypto from 'node:crypto';
import { fileURLToPath } from 'node:url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const MAX_PAYLOAD_BYTES = 16 * 1024 * 1024; // 16 MiB
const HEARTBEAT_INTERVAL_MS = 30_000;

const MIME_TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.htm': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.mjs': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.md': 'text/markdown; charset=utf-8',
  '.txt': 'text/plain; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.webp': 'image/webp',
  '.gif': 'image/gif',
  '.ico': 'image/x-icon',
  '.wasm': 'application/wasm',
  '.mp3': 'audio/mpeg',
  '.wav': 'audio/wav',
  '.ogg': 'audio/ogg',
};

function parsePort() {
  const args = process.argv.slice(2);
  for (let i = 0; i < args.length; i++) {
    if ((args[i] === '--port' || args[i] === '-p') && args[i + 1] !== undefined) {
      const parsed = Number(args[i + 1]);
      if (Number.isInteger(parsed) && parsed >= 0 && parsed <= 65535) return parsed;
    } else if (args[i].startsWith('--port=')) {
      const parsed = Number(args[i].slice(7));
      if (Number.isInteger(parsed) && parsed >= 0 && parsed <= 65535) return parsed;
    }
  }
  if (process.env.PORT !== undefined && process.env.PORT !== '') {
    const parsed = Number(process.env.PORT);
    if (Number.isInteger(parsed) && parsed >= 0 && parsed <= 65535) return parsed;
  }
  return 8080;
}

const HOST = process.env.HOST || '0.0.0.0';
const REQUESTED_PORT = parsePort();

/** @type {Map<string, { code: string, host: WsClient | null, guest: WsClient | null, hostName: string, guestName: string | null, mode: string, createdAt: number }>} */
const rooms = new Map();
/** @type {Set<WsClient>} */
const clients = new Set();

function getLocalIPv4Addresses() {
  const interfaces = os.networkInterfaces();
  const ips = [];
  for (const entries of Object.values(interfaces)) {
    if (!entries) continue;
    for (const info of entries) {
      if (info.family === 'IPv4' && !info.internal && info.address) {
        ips.push(info.address);
      }
    }
  }
  return [...new Set(ips)];
}

function getAccessibleUrls(port) {
  const lanIps = getLocalIPv4Addresses();
  const urls = lanIps.map((ip) => `http://${ip}:${port}/neon-fps-team.html`);
  urls.push(`http://localhost:${port}/neon-fps-team.html`);
  return urls;
}

function generateRoomCode() {
  for (let attempt = 0; attempt < 200; attempt++) {
    const code = String(crypto.randomInt(1000, 10000));
    if (!rooms.has(code)) return code;
  }
  for (let n = 1000; n <= 9999; n++) {
    const code = String(n);
    if (!rooms.has(code)) return code;
  }
  return null;
}

function encodeWsFrame(opcode, payloadBuf) {
  const data = Buffer.isBuffer(payloadBuf) ? payloadBuf : Buffer.from(payloadBuf);
  const len = data.length;
  let header;
  if (len < 126) {
    header = Buffer.allocUnsafe(2);
    header[0] = 0x80 | (opcode & 0x0f);
    header[1] = len;
  } else if (len <= 0xffff) {
    header = Buffer.allocUnsafe(4);
    header[0] = 0x80 | (opcode & 0x0f);
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.allocUnsafe(10);
    header[0] = 0x80 | (opcode & 0x0f);
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  return Buffer.concat([header, data]);
}

class WsClient {
  constructor(socket, head) {
    this.socket = socket;
    this.closed = false;
    this.closeSent = false;
    this.alive = true;
    this.roomCode = null;
    this.role = null;

    this._buf = Buffer.alloc(0);
    this._fragOpcode = null;
    this._fragChunks = [];
    this._fragBytes = 0;

    clients.add(this);

    socket.setNoDelay(true);

    socket.on('data', (chunk) => this._onData(chunk));
    socket.on('close', () => this._cleanup());
    socket.on('end', () => this._cleanup());
    socket.on('error', () => this._cleanup());

    if (head && head.length > 0) {
      this._onData(head);
    }
  }

  sendRaw(opcode, payload = Buffer.alloc(0)) {
    if (this.closed || this.socket.destroyed || !this.socket.writable) return false;
    try {
      this.socket.write(encodeWsFrame(opcode, payload));
      return true;
    } catch {
      this._cleanup();
      return false;
    }
  }

  sendText(text) {
    return this.sendRaw(0x1, Buffer.from(text, 'utf8'));
  }

  sendJson(obj) {
    return this.sendText(JSON.stringify(obj));
  }

  sendPing(payload = Buffer.alloc(0)) {
    return this.sendRaw(0x9, payload);
  }

  close(code = 1000, reason = '') {
    if (this.closed) return;
    if (!this.closeSent) {
      this.closeSent = true;
      const reasonBuf = Buffer.from(reason, 'utf8').subarray(0, 123);
      const body = Buffer.allocUnsafe(2 + reasonBuf.length);
      body.writeUInt16BE(code, 0);
      reasonBuf.copy(body, 2);
      this.sendRaw(0x8, body);
    }
    this._cleanup();
    try {
      this.socket.end();
    } catch {
      // ignore
    }
  }

  _onData(chunk) {
    if (this.closed) return;
    this._buf = this._buf.length === 0 ? chunk : Buffer.concat([this._buf, chunk]);

    while (!this.closed) {
      if (this._buf.length < 2) return;

      const b0 = this._buf[0];
      const b1 = this._buf[1];
      const fin = (b0 & 0x80) !== 0;
      const rsv = b0 & 0x70;
      const opcode = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      let payloadLen = b1 & 0x7f;
      let offset = 2;

      if (rsv !== 0) {
        this.close(1002, 'Unsupported RSV bits');
        return;
      }

      if (!masked) {
        this.close(1002, 'Client frames must be masked');
        return;
      }

      if (payloadLen === 126) {
        if (this._buf.length < offset + 2) return;
        payloadLen = this._buf.readUInt16BE(offset);
        offset += 2;
      } else if (payloadLen === 127) {
        if (this._buf.length < offset + 8) return;
        const bigLen = this._buf.readBigUInt64BE(offset);
        if (bigLen > BigInt(MAX_PAYLOAD_BYTES)) {
          this.close(1009, 'Message too large');
          return;
        }
        payloadLen = Number(bigLen);
        offset += 8;
      }

      const isControl = (opcode & 0x08) !== 0;
      if (isControl) {
        if (!fin || payloadLen > 125) {
          this.close(1002, 'Invalid control frame');
          return;
        }
      } else if (payloadLen > MAX_PAYLOAD_BYTES) {
        this.close(1009, 'Message too large');
        return;
      }

      const totalFrameLen = offset + 4 + payloadLen;
      if (this._buf.length < totalFrameLen) return;

      const maskKey = this._buf.subarray(offset, offset + 4);
      const maskedPayload = this._buf.subarray(offset + 4, totalFrameLen);
      const payload = Buffer.allocUnsafe(payloadLen);
      for (let i = 0; i < payloadLen; i++) {
        payload[i] = maskedPayload[i] ^ maskKey[i & 3];
      }

      this._buf = totalFrameLen === this._buf.length
        ? Buffer.alloc(0)
        : this._buf.subarray(totalFrameLen);

      this.alive = true;
      this._handleFrame(fin, opcode, payload);
    }
  }

  _handleFrame(fin, opcode, payload) {
    // Control frames
    if (opcode === 0x8) {
      // Close frame
      if (!this.closeSent) {
        this.closeSent = true;
        const closeCode = payload.length >= 2 ? payload.readUInt16BE(0) : 1000;
        const body = Buffer.allocUnsafe(2);
        body.writeUInt16BE(closeCode, 0);
        this.sendRaw(0x8, body);
      }
      this._cleanup();
      try {
        this.socket.end();
      } catch {
        // ignore
      }
      return;
    }

    if (opcode === 0x9) {
      // Ping -> Pong with identical payload
      this.sendRaw(0xA, payload);
      return;
    }

    if (opcode === 0xA) {
      // Pong
      this.alive = true;
      return;
    }

    // Data frames
    if (opcode === 0x1 || opcode === 0x2) {
      if (this._fragOpcode !== null) {
        this.close(1002, 'Unexpected new data frame during fragmentation');
        return;
      }
      if (fin) {
        this._dispatchMessage(opcode, payload);
      } else {
        this._fragOpcode = opcode;
        this._fragChunks = [payload];
        this._fragBytes = payload.length;
      }
      return;
    }

    if (opcode === 0x0) {
      if (this._fragOpcode === null) {
        this.close(1002, 'Unexpected continuation frame');
        return;
      }
      this._fragBytes += payload.length;
      if (this._fragBytes > MAX_PAYLOAD_BYTES) {
        this.close(1009, 'Fragmented message too large');
        return;
      }
      this._fragChunks.push(payload);
      if (fin) {
        const fullOpcode = this._fragOpcode;
        const fullPayload = Buffer.concat(this._fragChunks, this._fragBytes);
        this._fragOpcode = null;
        this._fragChunks = [];
        this._fragBytes = 0;
        this._dispatchMessage(fullOpcode, fullPayload);
      }
      return;
    }

    this.close(1002, 'Unsupported opcode');
  }

  _dispatchMessage(opcode, payload) {
    if (opcode !== 0x1) {
      this.sendJson({ type: 'error', code: 'unsupported_frame', message: 'Text JSON frames only' });
      return;
    }

    let msg;
    try {
      msg = JSON.parse(payload.toString('utf8'));
    } catch {
      this.sendJson({ type: 'error', code: 'invalid_json', message: 'Invalid JSON payload' });
      return;
    }

    if (!msg || typeof msg !== 'object') {
      this.sendJson({ type: 'error', code: 'invalid_message', message: 'Message must be a JSON object' });
      return;
    }

    handleProtocolMessage(this, msg);
  }

  _cleanup() {
    if (this.closed) return;
    this.closed = true;
    clients.delete(this);
    leaveCurrentRoom(this);
  }
}

function leaveCurrentRoom(client) {
  const code = client.roomCode;
  const role = client.role;
  if (!code) return;

  client.roomCode = null;
  client.role = null;

  const room = rooms.get(code);
  if (!room) return;

  if (role === 'host' && room.host === client) {
    room.host = null;
    const remainingGuest = room.guest;
    room.guest = null;
    room.guestName = null;
    rooms.delete(code);
    if (remainingGuest && !remainingGuest.closed) {
      remainingGuest.roomCode = null;
      remainingGuest.role = null;
      remainingGuest.sendJson({ type: 'peer_left', room: code });
    }
  } else if (role === 'guest' && room.guest === client) {
    room.guest = null;
    room.guestName = null;
    if (room.host && !room.host.closed) {
      room.host.sendJson({ type: 'peer_left', room: code });
    } else {
      rooms.delete(code);
    }
  } else if (!room.host && !room.guest) {
    rooms.delete(code);
  }
}

function handleProtocolMessage(client, msg) {
  switch (msg.type) {
    case 'ping': {
      client.sendJson({ type: 'pong', t: msg.t });
      return;
    }

    case 'create': {
      leaveCurrentRoom(client);

      let code;
      const requested = msg.room !== undefined && msg.room !== null ? String(msg.room).trim() : '';
      if (requested !== '') {
        if (rooms.has(requested)) {
          client.sendJson({
            type: 'error',
            code: 'room_exists',
            message: `Room ${requested} already exists`,
          });
          return;
        }
        code = requested;
      } else {
        code = generateRoomCode();
        if (!code) {
          client.sendJson({
            type: 'error',
            code: 'server_full',
            message: 'No available 4-digit room codes',
          });
          return;
        }
      }

      const hostName = typeof msg.name === 'string' && msg.name.trim()
        ? msg.name.trim().slice(0, 32)
        : 'Host';
      const mode = msg.mode === 'coop' ? 'coop' : 'pvp';

      rooms.set(code, {
        code,
        host: client,
        guest: null,
        hostName,
        guestName: null,
        mode,
        createdAt: Date.now(),
      });
      client.roomCode = code;
      client.role = 'host';

      client.sendJson({ type: 'created', room: code, role: 'host' });
      return;
    }

    case 'join': {
      leaveCurrentRoom(client);

      const code = msg.room !== undefined && msg.room !== null ? String(msg.room).trim() : '';
      const room = rooms.get(code);
      if (!room || !room.host || room.host.closed) {
        if (room && (!room.host || room.host.closed)) rooms.delete(code);
        client.sendJson({
          type: 'error',
          code: 'room_not_found',
          message: `Room ${code || '(empty)'} not found`,
        });
        return;
      }

      if (room.guest && !room.guest.closed) {
        client.sendJson({
          type: 'error',
          code: 'room_full',
          message: `Room ${code} is already full`,
        });
        return;
      }

      const guestName = typeof msg.name === 'string' && msg.name.trim()
        ? msg.name.trim().slice(0, 32)
        : 'Guest';

      room.guest = client;
      room.guestName = guestName;
      client.roomCode = code;
      client.role = 'guest';

      client.sendJson({
        type: 'joined',
        room: code,
        role: 'guest',
        hostName: room.hostName,
        mode: room.mode,
      });

      room.host.sendJson({
        type: 'peer_joined',
        room: code,
        guestName,
      });
      return;
    }

    case 'relay':
    case 'signal': {
      if (!client.roomCode || !client.role) return;
      const room = rooms.get(client.roomCode);
      if (!room) return;
      const peer = client.role === 'host' ? room.guest : room.host;
      if (peer && !peer.closed) {
        peer.sendJson({
          type: msg.type,
          from: client.role,
          payload: msg.payload,
        });
      }
      return;
    }

    case 'leave': {
      leaveCurrentRoom(client);
      return;
    }

    default: {
      client.sendJson({
        type: 'error',
        code: 'unknown_type',
        message: `Unknown message type: ${String(msg.type)}`,
      });
    }
  }
}

function getBoundPort() {
  const addr = server.address();
  return addr && typeof addr === 'object' ? addr.port : REQUESTED_PORT;
}

function handleHttpRequest(req, res) {
  const method = (req.method || 'GET').toUpperCase();
  let parsedUrl;
  try {
    parsedUrl = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);
  } catch {
    res.writeHead(400, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('Bad Request');
    return;
  }

  const pathname = parsedUrl.pathname;

  if (pathname === '/api/info') {
    const corsHeaders = {
      'Access-Control-Allow-Origin': '*',
      'Access-Control-Allow-Methods': 'GET, HEAD, OPTIONS',
      'Access-Control-Allow-Headers': 'Content-Type',
      'Cache-Control': 'no-store',
    };
    if (method === 'OPTIONS') {
      res.writeHead(204, corsHeaders);
      res.end();
      return;
    }
    if (method !== 'GET' && method !== 'HEAD') {
      res.writeHead(405, { ...corsHeaders, 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify({ ok: false, error: 'Method Not Allowed' }));
      return;
    }
    const body = JSON.stringify({
      ok: true,
      mode: 'lan-server',
      urls: getAccessibleUrls(getBoundPort()),
      rooms: rooms.size,
    });
    res.writeHead(200, {
      ...corsHeaders,
      'Content-Type': 'application/json; charset=utf-8',
      'Content-Length': Buffer.byteLength(body),
    });
    res.end(method === 'HEAD' ? undefined : body);
    return;
  }

  if (pathname === '/') {
    res.writeHead(302, { Location: '/neon-fps-team.html' });
    res.end();
    return;
  }

  if (method !== 'GET' && method !== 'HEAD') {
    res.writeHead(405, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('Method Not Allowed');
    return;
  }

  let decodedPath;
  try {
    decodedPath = decodeURIComponent(pathname);
  } catch {
    res.writeHead(400, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('Bad Request');
    return;
  }

  const relativePath = decodedPath.replace(/^\/+/, '');
  const resolvedPath = path.resolve(__dirname, relativePath);
  const rootPrefix = __dirname.endsWith(path.sep) ? __dirname : __dirname + path.sep;

  if (resolvedPath !== __dirname && !resolvedPath.startsWith(rootPrefix)) {
    res.writeHead(403, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('Forbidden');
    return;
  }

  fs.stat(resolvedPath, (err, stats) => {
    if (err || !stats.isFile()) {
      res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('Not Found');
      return;
    }

    const ext = path.extname(resolvedPath).toLowerCase();
    const contentType = MIME_TYPES[ext] || 'application/octet-stream';

    res.writeHead(200, {
      'Content-Type': contentType,
      'Content-Length': stats.size,
      'Cache-Control': ext === '.html' ? 'no-cache' : 'public, max-age=60',
    });

    if (method === 'HEAD') {
      res.end();
      return;
    }

    const stream = fs.createReadStream(resolvedPath);
    stream.on('error', () => {
      if (!res.headersSent) {
        res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' });
      }
      res.end('Internal Server Error');
    });
    stream.pipe(res);
  });
}

function handleUpgrade(req, socket, head) {
  let pathname = '';
  try {
    pathname = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`).pathname;
  } catch {
    socket.write('HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n');
    socket.destroy();
    return;
  }

  if (pathname !== '/ws') {
    socket.write('HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n');
    socket.destroy();
    return;
  }

  const upgradeHeader = String(req.headers.upgrade || '').toLowerCase();
  const wsKey = req.headers['sec-websocket-key'];
  if (upgradeHeader !== 'websocket' || typeof wsKey !== 'string' || !wsKey.trim()) {
    socket.write('HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n');
    socket.destroy();
    return;
  }

  const accept = crypto
    .createHash('sha1')
    .update(wsKey.trim() + WS_GUID)
    .digest('base64');

  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    `Sec-WebSocket-Accept: ${accept}\r\n` +
    '\r\n'
  );

  new WsClient(socket, head);
}

const server = http.createServer(handleHttpRequest);
server.on('upgrade', handleUpgrade);

const heartbeatTimer = setInterval(() => {
  for (const client of clients) {
    if (!client.alive) {
      client.close(1001, 'Ping timeout');
      continue;
    }
    client.alive = false;
    client.sendPing();
  }
}, HEARTBEAT_INTERVAL_MS);
heartbeatTimer.unref();

server.on('error', (err) => {
  if (err && err.code === 'EADDRINUSE') {
    console.error(`[Error] Port ${REQUESTED_PORT} is already in use / 端口 ${REQUESTED_PORT} 已被占用。`);
    console.error(`Try another port / 可换用其他端口: PORT=${REQUESTED_PORT + 1} node lan-server.mjs`);
  } else {
    console.error('[Error] Server error:', err);
  }
  process.exit(1);
});

server.listen(REQUESTED_PORT, HOST, () => {
  const port = getBoundPort();
  const lanIps = getLocalIPv4Addresses();
  const localhostUrl = `http://localhost:${port}/neon-fps-team.html`;

  console.log('');
  console.log('============================================================');
  console.log('  NEON FPS TEAM - LAN Room Server / 局域网联机房间服已启动');
  console.log('============================================================');
  console.log(`  Local  / 本机访问 : ${localhostUrl}`);
  if (lanIps.length > 0) {
    for (const ip of lanIps) {
      console.log(`  LAN    / 局域网   : http://${ip}:${port}/neon-fps-team.html`);
    }
    console.log(`  WS     / 联机地址 : ws://${lanIps[0]}:${port}/ws`);
  } else {
    console.log('  LAN    / 局域网   : (No external IPv4 detected / 未检测到局域网 IPv4)');
    console.log(`  WS     / 联机地址 : ws://127.0.0.1:${port}/ws`);
  }
  console.log(`  Info   / 状态接口 : http://localhost:${port}/api/info`);
  console.log('------------------------------------------------------------');
  console.log('  Share a LAN URL above with your friend on the same Wi-Fi,');
  console.log('  then create/join a 4-digit room code in the lobby!');
  console.log('  将上方「局域网」地址发给同一 Wi-Fi 下的队友，输入 4 位房间号即可联机。');
  console.log('  Press Ctrl+C to stop / 按 Ctrl+C 停止服务');
  console.log('============================================================');
  console.log('');
});

function shutdown() {
  clearInterval(heartbeatTimer);
  for (const client of clients) {
    client.close(1001, 'Server shutting down');
  }
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 1000).unref();
}

process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
