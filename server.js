'use strict';

const http = require('http');
const crypto = require('crypto');
const { URL } = require('url');

const PORT = parseInt(process.env.PORT, 10) || 8080;
const HEARTBEAT_INTERVAL = parseInt(process.env.HEARTBEAT_INTERVAL, 10) || 30000;

const stats = { startedAt: Date.now(), commentsReceived: 0, commentsBroadcast: 0, wsConnections: 0, wsConnectionsPeak: 0, wsMessagesSent: 0, httpRequests: 0 };
const wsClients = new Set();

function computeAcceptKey(key) {
  return crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
}

function encodeFrame(payload) {
  const data = Buffer.from(payload, 'utf-8');
  const len = data.length;
  let header;
  if (len < 126) { header = Buffer.alloc(2); header = 0x81; header = len; }
  else if (len < 65536) { header = Buffer.alloc(4); header = 0x81; header = 126; header.writeUInt16BE(len, 2); }
  else { header = Buffer.alloc(10); header = 0x81; header = 127; header.writeUInt32BE(0, 2); header.writeUInt32BE(len, 6); }
  return Buffer.concat([header, data]);
}

function encodePingFrame() { const f = Buffer.alloc(2); f = 0x89; f = 0; return f; }
function encodeCloseFrame() { const f = Buffer.alloc(2); f = 0x88; f = 0; return f; }

function handleUpgrade(req, socket) {
  const key = req.headers['sec-websocket-key'];
  if (!key) { socket.write('HTTP/1.1 400 Bad Request\r\n\r\n'); socket.destroy(); return; }
  const acceptKey = computeAcceptKey(key);
  socket.write(['HTTP/1.1 101 Switching Protocols', 'Upgrade: websocket', 'Connection: Upgrade', 'Sec-WebSocket-Accept: ' + acceptKey, '', ''].join('\r\n'));
  const client = { socket, isAlive: true, buffer: Buffer.alloc(0) };
  stats.wsConnections++;
  stats.wsConnectionsPeak = Math.max(stats.wsConnectionsPeak, stats.wsConnections);
  const ip = req.headers['x-forwarded-for'] || socket.remoteAddress || 'unknown';
  console.log('[ws] +1 client (' + ip + ') total: ' + stats.wsConnections);
  socket.write(encodeFrame(JSON.stringify({ type: 'connected', message: 'Relay server connected', clients: stats.wsConnections })));
  client.wsSend = (msg) => { if (!socket.destroyed) { socket.write(encodeFrame(msg)); stats.wsMessagesSent++; } };
  wsClients.add(client);
  socket.on('data', (chunk) => {
    client.buffer = Buffer.concat([client.buffer, chunk]);
    while (client.buffer.length >= 2) {
      const firstByte = client.buffer; const secondByte = client.buffer;
      const opcode = firstByte & 0x0f; const masked = (secondByte & 0x80) !== 0;
      let payloadLen = secondByte & 0x7f; let headerLen = 2;
      if (payloadLen === 126) { if (client.buffer.length < 4) break; payloadLen = client.buffer.readUInt16BE(2); headerLen = 4; }
      else if (payloadLen === 127) { if (client.buffer.length < 10) break; payloadLen = client.buffer.readUInt32BE(6); headerLen = 10; }
      const maskSize = masked ? 4 : 0; const totalLen = headerLen + maskSize + payloadLen;
      if (client.buffer.length < totalLen) break;
      client.buffer = client.buffer.slice(totalLen);
      if (opcode === 0x0a) { client.isAlive = true; }
      else if (opcode === 0x08) { socket.write(encodeCloseFrame()); socket.end(); return; }
    }
  });
  socket.on('close', () => { wsClients.delete(client); stats.wsConnections--; console.log('[ws] -1 client total: ' + stats.wsConnections); });
  socket.on('error', (err) => { console.error('[ws] error:', err.message); wsClients.delete(client); stats.wsConnections--; });
}

function broadcast(message) {
  let sent = 0;
  for (const client of wsClients) { if (!client.socket.destroyed && client.wsSend) { client.wsSend(message); sent++; } }
  return sent;
}

const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'POST, GET, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
  if (req.method === 'OPTIONS') { res.writeHead(204); res.end(); return; }
  const url = new URL(req.url, 'http://' + (req.headers.host || 'localhost'));

  if (url.pathname === '/health' && req.method === 'GET') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ status: 'ok', uptime: Math.floor((Date.now() - stats.startedAt) / 1000), clients: stats.wsConnections, clientsPeak: stats.wsConnectionsPeak, commentsReceived: stats.commentsReceived, commentsBroadcast: stats.commentsBroadcast }));
    return;
  }
  if (url.pathname === '/stats' && req.method === 'GET') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify(stats));
    return;
  }
  if (url.pathname === '/api/comment' && req.method === 'POST') {
    stats.httpRequests++;
    let body = '';
    req.on('data', (chunk) => { body += chunk; });
    req.on('end', () => {
      let payload;
      try { payload = JSON.parse(body); } catch (e) { res.writeHead(400, { 'Content-Type': 'application/json' }); res.end(JSON.stringify({ error: 'Invalid JSON' })); return; }
      const { nickname, content, timestamp } = payload;
      if (!nickname || !content) { res.writeHead(400, { 'Content-Type': 'application/json' }); res.end(JSON.stringify({ error: 'Missing nickname or content' })); return; }
      const option = String(content).trim().toUpperCase();
      if (!/^[ABCD]$/.test(option)) { res.writeHead(200, { 'Content-Type': 'application/json' }); res.end(JSON.stringify({ ok: true, filtered: true })); return; }
      const message = JSON.stringify({ nickname: String(nickname).slice(0, 50), content: option, timestamp: timestamp || Date.now() });
      stats.commentsReceived++;
      const sent = broadcast(message);
      stats.commentsBroadcast += sent;
      console.log('[comment] ' + nickname + ' -> ' + option + ' (' + sent + ' clients)');
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true, broadcast: sent }));
    });
    return;
  }
  res.writeHead(404, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify({ error: 'Not Found' }));
});

server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url, 'http://' + (req.headers.host || 'localhost'));
  if (url.pathname === '/ws') { handleUpgrade(req, socket); }
  else { socket.write('HTTP/1.1 404 Not Found\r\n\r\n'); socket.destroy(); }
});

const heartbeatTimer = setInterval(() => {
  for (const client of wsClients) {
    if (!client.isAlive) { client.socket.write(encodeCloseFrame()); client.socket.end(); continue; }
    client.isAlive = false;
    if (!client.socket.destroyed) { client.socket.write(encodePingFrame()); }
  }
}, HEARTBEAT_INTERVAL);

server.listen(PORT, () => {
  console.log('');
  console.log('Quiz Relay Server');
  console.log('  Port: ' + PORT);
  console.log('  Health: http://localhost:' + PORT + '/health');
  console.log('  Comment: POST http://localhost:' + PORT + '/api/comment');
  console.log('  WS: ws://localhost:' + PORT + '/ws');
  console.log('');
});

function shutdown(signal) {
  console.log('[relay] ' + signal + ' received, shutting down...');
  clearInterval(heartbeatTimer);
  for (const client of wsClients) { client.socket.write(encodeCloseFrame()); client.socket.end(); }
  wsClients.clear();
  server.close(() => { console.log('[relay] Server closed'); process.exit(0); });
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
