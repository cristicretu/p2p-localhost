/**
 * Minimal static file server for `viewer/`.
 *
 * Serves ONLY static assets from viewer/ (index.html, sw.js, /_p2p/*.js).
 * Contains ZERO HTTP proxy routes and ZERO backend API endpoints.
 *
 * Optional `enableLocalSignal: true` attaches a tiny local WebSocket pub/sub
 * broker at `/_signal` strictly for offline/CI tests (relaying only AES-256-GCM
 * encrypted SDP handshakes and counting every byte transferred).
 */

import http from 'node:http';
import crypto from 'node:crypto';
import fs from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
export const VIEWER_DIR = path.resolve(__dirname, '..', 'viewer');

const MIME_TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.mjs': 'application/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.ico': 'image/x-icon',
};

/**
 * Minimal RFC 6455 WebSocket upgrade + text frame handler (zero external deps).
 * Used ONLY when `enableLocalSignal: true` for offline local testing / E2E CI.
 */
function attachLocalWsSignal(server) {
  const subs = new Map(); // topic -> Set<socket>
  const stats = { messages: 0, bytes: 0 };

  function sendWsText(socket, text) {
    if (socket.destroyed) return;
    const payload = Buffer.from(text, 'utf8');
    let header;
    if (payload.length < 126) {
      header = Buffer.from([0x81, payload.length]);
    } else if (payload.length < 65536) {
      header = Buffer.alloc(4);
      header[0] = 0x81;
      header[1] = 126;
      header.writeUInt16BE(payload.length, 2);
    } else {
      header = Buffer.alloc(10);
      header[0] = 0x81;
      header[1] = 127;
      header.writeBigUInt64BE(BigInt(payload.length), 2);
    }
    socket.write(Buffer.concat([header, payload]));
  }

  server.on('upgrade', (req, socket) => {
    if (req.url !== '/_signal') {
      socket.destroy();
      return;
    }
    const key = req.headers['sec-websocket-key'];
    if (!key) {
      socket.destroy();
      return;
    }
    const accept = crypto
      .createHash('sha1')
      .update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11')
      .digest('base64');

    socket.write(
      'HTTP/1.1 101 Switching Protocols\r\n' +
        'Upgrade: websocket\r\n' +
        'Connection: Upgrade\r\n' +
        `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
    );

    const clientTopics = new Set();
    let buf = Buffer.alloc(0);

    const cleanup = () => {
      for (const t of clientTopics) {
        subs.get(t)?.delete(socket);
        if (subs.get(t)?.size === 0) subs.delete(t);
      }
      clientTopics.clear();
    };

    socket.on('close', cleanup);
    socket.on('error', cleanup);

    socket.on('data', (chunk) => {
      buf = Buffer.concat([buf, chunk]);
      while (buf.length >= 2) {
        const opcode = buf[0] & 0x0f;
        const masked = (buf[1] & 0x80) !== 0;
        let len = buf[1] & 0x7f;
        let offset = 2;
        if (len === 126) {
          if (buf.length < 4) return;
          len = buf.readUInt16BE(2);
          offset = 4;
        } else if (len === 127) {
          if (buf.length < 10) return;
          len = Number(buf.readBigUInt64BE(2));
          offset = 10;
        }
        const maskLen = masked ? 4 : 0;
        if (buf.length < offset + maskLen + len) return;

        let payload = buf.subarray(offset + maskLen, offset + maskLen + len);
        if (masked) {
          const mask = buf.subarray(offset, offset + 4);
          const unmasked = Buffer.allocUnsafe(len);
          for (let i = 0; i < len; i++) {
            unmasked[i] = payload[i] ^ mask[i & 3];
          }
          payload = unmasked;
        }
        buf = buf.subarray(offset + maskLen + len);

        if (opcode === 0x08) {
          socket.end();
          return;
        }
        if (opcode === 0x09) {
          // Pong
          socket.write(Buffer.from([0x8a, 0x00]));
          continue;
        }
        if (opcode !== 0x01) continue;

        try {
          const msg = JSON.parse(payload.toString('utf8'));
          if (msg.op === 'sub' && typeof msg.topic === 'string') {
            if (!subs.has(msg.topic)) subs.set(msg.topic, new Set());
            subs.get(msg.topic).add(socket);
            clientTopics.add(msg.topic);
          } else if (msg.op === 'pub' && typeof msg.topic === 'string' && typeof msg.payload === 'string') {
            stats.messages++;
            stats.bytes += payload.length;
            const targets = subs.get(msg.topic);
            if (targets) {
              const out = JSON.stringify({ op: 'msg', topic: msg.topic, payload: msg.payload });
              for (const peer of targets) {
                if (peer !== socket) sendWsText(peer, out);
              }
            }
          }
        } catch {}
      }
    });
  });

  return stats;
}

/**
 * Start a static HTTP server serving `viewer/`.
 */
export async function startStaticViewerServer({
  host = 'localhost',
  port = 0,
  enableLocalSignal = false,
} = {}) {
  const server = http.createServer(async (req, res) => {
    const reqUrl = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);
    let pathname = decodeURIComponent(reqUrl.pathname);

    // Map / -> viewer/index.html, /sw.js -> viewer/sw.js, /_p2p/<file> -> viewer/_p2p/<file>
    let relPath;
    if (pathname === '/' || pathname === '/index.html') {
      relPath = 'index.html';
    } else if (pathname === '/sw.js') {
      relPath = 'sw.js';
    } else if (pathname.startsWith('/_p2p/')) {
      relPath = pathname.slice(1);
    } else {
      res.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' });
      res.end('Not found (static viewer only — start tunnel first)');
      return;
    }

    const fullPath = path.resolve(VIEWER_DIR, relPath);
    if (!fullPath.startsWith(VIEWER_DIR + path.sep) && fullPath !== VIEWER_DIR) {
      res.writeHead(403);
      res.end('Forbidden');
      return;
    }

    try {
      const data = await fs.readFile(fullPath);
      const ext = path.extname(fullPath);
      const headers = {
        'content-type': MIME_TYPES[ext] || 'application/octet-stream',
        'cache-control': 'no-cache',
      };
      if (relPath === 'sw.js') {
        headers['service-worker-allowed'] = '/';
      }
      res.writeHead(200, headers);
      res.end(data);
    } catch {
      res.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' });
      res.end('Not found');
    }
  });

  const signalStats = enableLocalSignal ? attachLocalWsSignal(server) : null;

  // Open tabs and other shares keep their connections, and close() would wait for them forever
  const sockets = new Set();
  server.on('connection', (socket) => {
    sockets.add(socket);
    socket.on('close', () => sockets.delete(socket));
  });

  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, host === 'localhost' ? '127.0.0.1' : host, resolve);
  });

  const addr = server.address();
  const actualPort = typeof addr === 'object' && addr ? addr.port : port;
  const origin = `http://${host}:${actualPort}`;
  const signalUrl = enableLocalSignal ? `ws://${host}:${actualPort}/_signal` : null;

  return {
    origin,
    port: actualPort,
    signalUrl,
    signalStats,
    close() {
      return new Promise((resolve) => {
        server.close(() => resolve());
        for (const socket of sockets) socket.destroy();
      });
    },
  };
}
