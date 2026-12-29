/**
 * Rich zero-dependency local demo server for testing and benchmarking p2p-localhost.
 *
 * Endpoints:
 *  GET  /                    Interactive HTML page referencing CSS, JS, PNG, and 30 SVG tiles
 *  GET  /assets/style.css    Stylesheet
 *  GET  /assets/app.js       Client script exercising API/SSE/WS interactively
 *  GET  /assets/logo.png     Valid generated 32x32 PNG binary image
 *  GET  /assets/tile-<n>.svg 30 distinct SVG assets for concurrency testing
 *  POST /api/echo            Echoes JSON or binary body + SHA-256 digest
 *  GET  /api/sse             Server-Sent Events streaming 5 ticks (40ms interval)
 *  GET  /api/blob?mb=10      Deterministic binary stream with X-Blob-Sha256 header
 *  GET  /api/redirect        302 redirect to absolute http://127.0.0.1:<port>/api/redirect-target
 *  GET  /api/redirect-target JSON confirmation of redirect
 *  GET  /api/empty           204 No Content
 *  GET  /api/missing         404 Not Found with custom header
 *  WS   /ws                  RFC 6455 WebSocket echo (text and binary)
 */

import http from 'node:http';
import crypto from 'node:crypto';
import zlib from 'node:zlib';

// Generate a valid minimal 32x32 RGBA PNG with a crisp checkerboard pattern
function generateDemoPng() {
  const width = 32;
  const height = 32;
  const raw = Buffer.alloc((width * 4 + 1) * height);
  for (let y = 0; y < height; y++) {
    const rowStart = y * (width * 4 + 1);
    raw[rowStart] = 0; // filter: None
    for (let x = 0; x < width; x++) {
      const px = rowStart + 1 + x * 4;
      const dark = ((x >> 3) + (y >> 3)) % 2 === 0;
      const v = dark ? 17 : 235;
      raw[px] = v;
      raw[px + 1] = v;
      raw[px + 2] = v;
      raw[px + 3] = 255;
    }
  }

  function crc32(buf) {
    let c = 0xffffffff;
    for (let i = 0; i < buf.length; i++) {
      c ^= buf[i];
      for (let k = 0; k < 8; k++) {
        c = (c >>> 1) ^ (0xedb88320 & -(c & 1));
      }
    }
    return (c ^ 0xffffffff) >>> 0;
  }

  function chunk(type, data) {
    const len = Buffer.alloc(4);
    len.writeUInt32BE(data.length, 0);
    const t = Buffer.from(type, 'ascii');
    const crcBuf = Buffer.alloc(4);
    crcBuf.writeUInt32BE(crc32(Buffer.concat([t, data])), 0);
    return Buffer.concat([len, t, data, crcBuf]);
  }

  const ihdr = Buffer.alloc(13);
  ihdr.writeUInt32BE(width, 0);
  ihdr.writeUInt32BE(height, 4);
  ihdr[8] = 8; // bit depth
  ihdr[9] = 6; // RGBA
  ihdr[10] = 0;
  ihdr[11] = 0;
  ihdr[12] = 0;

  const idat = zlib.deflateSync(raw);
  const sig = Buffer.from([137, 80, 78, 71, 13, 10, 26, 10]);
  return Buffer.concat([sig, chunk('IHDR', ihdr), chunk('IDAT', idat), chunk('IEND', Buffer.alloc(0))]);
}

const DEMO_PNG = generateDemoPng();

// Deterministic blob cache keyed by byte size so repeated benchmarks are zero-overhead
const blobCache = new Map();
function getDeterministicBlob(mb) {
  const clampedMb = Math.max(1, Math.min(50, Math.floor(mb)));
  if (blobCache.has(clampedMb)) return blobCache.get(clampedMb);

  const totalBytes = clampedMb * 1024 * 1024;
  const buf = Buffer.allocUnsafe(totalBytes);
  // Fast deterministic xorshift32 fill (non-compressible pseudo-random bytes)
  let x = 0x12345678 ^ clampedMb;
  for (let i = 0; i < totalBytes; i += 4) {
    x ^= x << 13;
    x ^= x >>> 17;
    x ^= x << 5;
    buf.writeUInt32LE(x >>> 0, i);
  }
  const sha256 = crypto.createHash('sha256').update(buf).digest('hex');
  const entry = { buf, sha256 };
  blobCache.set(clampedMb, entry);
  return entry;
}

function attachWsEcho(server) {
  function sendFrame(socket, opcode, payload) {
    if (socket.destroyed) return;
    let header;
    if (payload.length < 126) {
      header = Buffer.from([0x80 | opcode, payload.length]);
    } else if (payload.length < 65536) {
      header = Buffer.alloc(4);
      header[0] = 0x80 | opcode;
      header[1] = 126;
      header.writeUInt16BE(payload.length, 2);
    } else {
      header = Buffer.alloc(10);
      header[0] = 0x80 | opcode;
      header[1] = 127;
      header.writeBigUInt64BE(BigInt(payload.length), 2);
    }
    socket.write(Buffer.concat([header, payload]));
  }

  server.on('upgrade', (req, socket) => {
    const u = new URL(req.url || '/', 'http://localhost');
    if (u.pathname !== '/ws') {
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

    let buf = Buffer.alloc(0);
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
          for (let i = 0; i < len; i++) unmasked[i] = payload[i] ^ mask[i & 3];
          payload = unmasked;
        }
        buf = buf.subarray(offset + maskLen + len);

        if (opcode === 0x08) {
          sendFrame(socket, 0x08, Buffer.alloc(0));
          socket.end();
          return;
        }
        if (opcode === 0x09) {
          sendFrame(socket, 0x0a, payload);
        } else if (opcode === 0x01) {
          const text = payload.toString('utf8');
          sendFrame(socket, 0x01, Buffer.from(`echo:${text}`, 'utf8'));
        } else if (opcode === 0x02) {
          sendFrame(socket, 0x02, payload);
        }
      }
    });
  });
}

const INDEX_HTML = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Local Demo App</title>
  <link rel="stylesheet" href="/assets/style.css" />
</head>
<body>
  <main class="wrap">
    <header class="hdr">
      <img id="demo-logo" src="/assets/logo.png" width="32" height="32" alt="Demo mark" />
      <h1>Local Demo App</h1>
    </header>
    <p id="js-status">Loading script...</p>
    <section class="controls">
      <button id="btn-echo" type="button">Test POST /api/echo</button>
      <button id="btn-sse" type="button">Test SSE /api/sse</button>
      <button id="btn-ws" type="button">Test WebSocket /ws</button>
    </section>
    <pre id="output"></pre>
    <div id="tile-grid" class="tiles"></div>
  </main>
  <script src="/assets/app.js"></script>
</body>
</html>`;

const STYLE_CSS = `body {
  margin: 0;
  font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
  background: #ffffff;
  color: #111111;
}
.wrap {
  max-width: 720px;
  margin: 40px auto;
  padding: 0 20px;
}
.hdr {
  display: flex;
  align-items: center;
  gap: 12px;
}
h1 {
  margin: 0;
  font-size: 22px;
  font-weight: 600;
}
.controls {
  display: flex;
  gap: 8px;
  margin: 16px 0;
}
button {
  padding: 7px 12px;
  border: 1px solid #d4d4d8;
  border-radius: 6px;
  background: #fafafa;
  color: #111111;
  font-size: 13px;
  cursor: pointer;
}
pre {
  padding: 12px;
  border: 1px solid #e4e4e7;
  border-radius: 6px;
  background: #fafafa;
  font-size: 12px;
  min-height: 44px;
  white-space: pre-wrap;
}
.tiles {
  display: grid;
  grid-template-columns: repeat(10, 24px);
  gap: 6px;
  margin-top: 16px;
}`;

const APP_JS = `(() => {
  const statusEl = document.getElementById('js-status');
  const outEl = document.getElementById('output');
  const grid = document.getElementById('tile-grid');

  statusEl.textContent = 'App script ready';
  window.__demoAppLoaded = true;

  for (let i = 0; i < 30; i++) {
    const img = document.createElement('img');
    img.src = '/assets/tile-' + i + '.svg';
    img.width = 24;
    img.height = 24;
    img.alt = 'Tile ' + i;
    grid.appendChild(img);
  }

  document.getElementById('btn-echo').onclick = async () => {
    const res = await fetch('/api/echo', {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-demo': 'yes' },
      body: JSON.stringify({ hello: 'world', n: 42 }),
    });
    outEl.textContent = JSON.stringify(await res.json(), null, 2);
  };

  document.getElementById('btn-sse').onclick = () => {
    outEl.textContent = '';
    const es = new EventSource('/api/sse');
    es.onmessage = (ev) => {
      outEl.textContent += ev.data + '\\n';
      if (ev.data.includes('"done":true')) es.close();
    };
  };

  document.getElementById('btn-ws').onclick = () => {
    const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
    const ws = new WebSocket(proto + '//' + location.host + '/ws');
    ws.onopen = () => ws.send('ping-over-p2p');
    ws.onmessage = (ev) => {
      outEl.textContent = 'WS received: ' + ev.data;
      ws.close();
    };
  };
})();`;

export async function startDemoServer({ port = 0, host = '127.0.0.1' } = {}) {
  let requestCount = 0;

  const server = http.createServer((req, res) => {
    requestCount++;
    const actualPort = server.address()?.port || port;
    const u = new URL(req.url || '/', `http://127.0.0.1:${actualPort}`);

    if (req.method === 'GET' && u.pathname === '/') {
      res.writeHead(200, {
        'content-type': 'text/html; charset=utf-8',
        'x-frame-options': 'DENY', // Verify proxy strips X-Frame-Options!
      });
      res.end(INDEX_HTML);
      return;
    }

    if (req.method === 'GET' && u.pathname === '/assets/style.css') {
      res.writeHead(200, { 'content-type': 'text/css; charset=utf-8' });
      res.end(STYLE_CSS);
      return;
    }

    if (req.method === 'GET' && u.pathname === '/assets/app.js') {
      res.writeHead(200, { 'content-type': 'application/javascript; charset=utf-8' });
      res.end(APP_JS);
      return;
    }

    if (req.method === 'GET' && u.pathname === '/assets/logo.png') {
      res.writeHead(200, {
        'content-type': 'image/png',
        'content-length': String(DEMO_PNG.length),
      });
      res.end(DEMO_PNG);
      return;
    }

    const tileMatch = /^\/assets\/tile-(\d+)\.svg$/.exec(u.pathname);
    if (req.method === 'GET' && tileMatch) {
      const idx = Number(tileMatch[1]);
      const shade = 40 + ((idx * 7) % 180);
      const svg = `<svg xmlns="http://www.w3.org/2000/svg" width="24" height="24" data-tile="${idx}"><rect width="24" height="24" fill="rgb(${shade},${shade},${shade})"/></svg>`;
      res.writeHead(200, {
        'content-type': 'image/svg+xml',
        'x-tile-index': String(idx),
      });
      res.end(svg);
      return;
    }

    if (u.pathname === '/api/echo') {
      const chunks = [];
      req.on('data', (c) => chunks.push(c));
      req.on('end', () => {
        const body = Buffer.concat(chunks);
        const sha256 = crypto.createHash('sha256').update(body).digest('hex');
        const ct = req.headers['content-type'] || '';
        let json = null;
        if (ct.includes('application/json') && body.length > 0) {
          try { json = JSON.parse(body.toString('utf8')); } catch {}
        }
        res.writeHead(200, {
          'content-type': 'application/json; charset=utf-8',
          'x-echo-method': req.method,
        });
        res.end(
          JSON.stringify({
            ok: true,
            method: req.method,
            byteLength: body.length,
            sha256,
            json,
            customHeader: req.headers['x-demo'] || null,
            hostHeader: req.headers['host'] || null,
          })
        );
      });
      return;
    }

    if (req.method === 'GET' && u.pathname === '/api/sse') {
      const count = Math.max(1, Math.min(20, Number(u.searchParams.get('count') || 5)));
      const intervalMs = Math.max(10, Math.min(500, Number(u.searchParams.get('interval') || 40)));
      res.writeHead(200, {
        'content-type': 'text/event-stream; charset=utf-8',
        'cache-control': 'no-cache',
        connection: 'keep-alive',
      });
      res.flushHeaders();

      let i = 0;
      const sendTick = () => {
        if (res.writableEnded || res.destroyed) return;
        i++;
        const done = i >= count;
        res.write(`data: ${JSON.stringify({ seq: i, ts: Date.now(), done })}\n\n`);
        if (done) {
          res.end();
        } else {
          timer = setTimeout(sendTick, intervalMs);
        }
      };
      let timer = setTimeout(sendTick, 5);
      req.on('close', () => clearTimeout(timer));
      return;
    }

    if (req.method === 'GET' && u.pathname === '/api/blob') {
      const mb = Number(u.searchParams.get('mb') || 10);
      const { buf, sha256 } = getDeterministicBlob(mb);
      res.writeHead(200, {
        'content-type': 'application/octet-stream',
        'content-length': String(buf.length),
        'x-blob-sha256': sha256,
        'x-blob-bytes': String(buf.length),
      });
      const step = 65536;
      let offset = 0;
      const writeMore = () => {
        while (offset < buf.length) {
          if (res.destroyed) return;
          const end = Math.min(offset + step, buf.length);
          const ok = res.write(buf.subarray(offset, end));
          offset = end;
          if (!ok) {
            res.once('drain', writeMore);
            return;
          }
        }
        res.end();
      };
      writeMore();
      return;
    }

    if (req.method === 'GET' && u.pathname === '/api/redirect') {
      res.writeHead(302, {
        location: `http://127.0.0.1:${actualPort}/api/redirect-target?ok=1`,
      });
      res.end();
      return;
    }

    if (req.method === 'GET' && u.pathname === '/api/redirect-target') {
      res.writeHead(200, { 'content-type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify({ redirected: true, ok: u.searchParams.get('ok') }));
      return;
    }

    if (req.method === 'GET' && u.pathname === '/api/empty') {
      res.writeHead(204, { 'x-empty': 'true' });
      res.end();
      return;
    }

    if (req.method === 'HEAD' && u.pathname === '/api/head') {
      res.writeHead(200, { 'x-head-ok': '1', 'content-length': '12345' });
      res.end();
      return;
    }

    res.writeHead(404, {
      'content-type': 'application/json; charset=utf-8',
      'x-demo-status': 'missing',
    });
    res.end(JSON.stringify({ error: 'not_found', path: u.pathname }));
  });

  attachWsEcho(server);

  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, host, resolve);
  });

  const addr = server.address();
  const actualPort = typeof addr === 'object' && addr ? addr.port : port;

  return {
    port: actualPort,
    origin: `http://${host}:${actualPort}`,
    getRequestCount: () => requestCount,
    close() {
      return new Promise((resolve) => server.close(() => resolve()));
    },
  };
}

// Run standalone if invoked directly
if (process.argv[1] && new URL(import.meta.url).pathname === process.argv[1]) {
  const port = Number(process.argv[2] || 3000);
  const demo = await startDemoServer({ port });
  console.log(`Demo server listening at ${demo.origin}`);
}
