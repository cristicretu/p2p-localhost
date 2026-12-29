/**
 * p2p-localhost Service Worker Reverse Proxy
 *
 * Intercepts same-origin fetch events and multiplexes them over a MessageChannel
 * to the live WebRTC DataChannel held by the viewer shell window.
 *
 * Supports:
 *  - GET / POST / PUT / PATCH / DELETE / HEAD / OPTIONS
 *  - Streaming responses (SSE, chunked HTML, large binary downloads) via ReadableStream
 *  - Request body uploads (JSON, FormData, binary)
 *  - HTTP redirects (301/302/303/307/308), null-body statuses (204/205/304), custom headers
 *  - Stream cancellation (ReadableStream.cancel -> REQ_ABORT upstream)
 *  - Automatic MessagePort re-attachment if the browser restarts an idle Service Worker
 *  - Same-origin WebSocket shim injection for text/html documents
 */

const NULL_BODY_STATUSES = new Set([101, 204, 205, 304]);
const WS_SHIM_TAG = new TextEncoder().encode('<script src="/_p2p/ws-shim.js"></script>');
const textDecoder = new TextDecoder();

let bridgePort = null;
let bridgeWaiters = [];
let nextStreamId = 1;
const activeStreams = new Map(); // streamId -> { resolveHead, rejectHead, controller, injectShim, shimInjected }

self.addEventListener('install', () => {
  self.skipWaiting();
});

self.addEventListener('activate', (event) => {
  event.waitUntil(self.clients.claim());
});

function failAllStreams(reason) {
  for (const [, st] of activeStreams) {
    if (st.resolveHead) {
      st.resolveHead(
        new Response(`p2p-localhost: ${reason}`, {
          status: 502,
          statusText: 'Bad Gateway',
          headers: { 'content-type': 'text/plain; charset=utf-8' },
        })
      );
      st.resolveHead = null;
    } else if (st.controller) {
      try {
        st.controller.error(new Error(reason));
      } catch {}
    }
  }
  activeStreams.clear();
}

/**
 * Byte-safe ASCII splice of WS shim tag after <head...> (or at offset 0).
 * Never decodes/re-encodes UTF-8 so split multi-byte sequences at chunk boundaries remain intact.
 */
function spliceWsShimBytes(chunk) {
  const limit = Math.min(chunk.byteLength, 4096);
  let insertAt = 0;

  // Search for "<head" (case-insensitive) within first 4 KiB
  for (let i = 0; i + 5 < limit; i++) {
    if (
      chunk[i] === 0x3c && // '<'
      (chunk[i + 1] === 0x68 || chunk[i + 1] === 0x48) && // h/H
      (chunk[i + 2] === 0x65 || chunk[i + 2] === 0x45) && // e/E
      (chunk[i + 3] === 0x61 || chunk[i + 3] === 0x41) && // a/A
      (chunk[i + 4] === 0x64 || chunk[i + 4] === 0x44) && // d/D
      (chunk[i + 5] === 0x3e || chunk[i + 5] === 0x20 || chunk[i + 5] === 0x09 || chunk[i + 5] === 0x0a || chunk[i + 5] === 0x0d)
    ) {
      for (let j = i + 5; j < limit; j++) {
        if (chunk[j] === 0x3e) {
          insertAt = j + 1;
          break;
        }
      }
      if (insertAt > 0) break;
    }
  }

  const out = new Uint8Array(chunk.byteLength + WS_SHIM_TAG.byteLength);
  if (insertAt > 0) {
    out.set(chunk.subarray(0, insertAt), 0);
    out.set(WS_SHIM_TAG, insertAt);
    out.set(chunk.subarray(insertAt), insertAt + WS_SHIM_TAG.byteLength);
  } else {
    out.set(WS_SHIM_TAG, 0);
    out.set(chunk, WS_SHIM_TAG.byteLength);
  }
  return out;
}

function handleBridgeMessage(event) {
  const msg = event.data;
  if (!msg || typeof msg !== 'object') return;

  if (msg.type === 'PING') {
    bridgePort?.postMessage({ type: 'PONG', ts: msg.ts });
    return;
  }

  const st = activeStreams.get(msg.streamId);
  if (!st) return;

  if (msg.type === 'RES_FULL') {
    activeStreams.delete(msg.streamId);
    const payload = new Uint8Array(msg.buf, msg.offset || 0, msg.length ?? msg.buf.byteLength);
    const headLen =
      ((payload[0] << 24) | (payload[1] << 16) | (payload[2] << 8) | payload[3]) >>> 0;
    const head = JSON.parse(textDecoder.decode(payload.subarray(4, 4 + headLen)));
    const headers = new Headers();
    if (Array.isArray(head.headers)) {
      for (const [k, v] of head.headers) {
        try { headers.append(k, v); } catch {}
      }
    }
    const status = head.status || 200;
    const statusText = head.statusText || '';
    const noBody = st.method === 'HEAD' || NULL_BODY_STATUSES.has(status);
    const resolveHead = st.resolveHead;
    st.resolveHead = null;

    if (noBody) {
      resolveHead?.(new Response(null, { status, statusText, headers }));
      return;
    }

    let bodyBytes = payload.subarray(4 + headLen);
    const contentType = (headers.get('content-type') || '').toLowerCase();
    if (st.canInjectShim && status === 200 && contentType.includes('text/html')) {
      headers.delete('content-length');
      bodyBytes = spliceWsShimBytes(bodyBytes);
    }

    resolveHead?.(new Response(bodyBytes, { status, statusText, headers }));
    return;
  }

  if (msg.type === 'RES_HEAD') {
    const headers = new Headers();
    if (Array.isArray(msg.headers)) {
      for (const [k, v] of msg.headers) {
        try {
          headers.append(k, v);
        } catch {
          // Ignore forbidden/malformed header names
        }
      }
    }

    const status = msg.status || 200;
    const statusText = msg.statusText || '';
    const contentType = (headers.get('content-type') || '').toLowerCase();
    const shouldInjectShim =
      st.canInjectShim && status === 200 && contentType.includes('text/html');

    if (shouldInjectShim) {
      headers.delete('content-length');
      st.injectShim = true;
    }

    const noBody = msg.fin || st.method === 'HEAD' || NULL_BODY_STATUSES.has(status);
    const resolveHead = st.resolveHead;
    st.resolveHead = null;

    if (noBody) {
      activeStreams.delete(msg.streamId);
      resolveHead?.(new Response(null, { status, statusText, headers }));
      return;
    }

    const streamId = msg.streamId;
    const readable = new ReadableStream({
      start(controller) {
        st.controller = controller;
        // Drain any chunks that somehow arrived synchronously
        if (st.earlyChunks.length > 0) {
          for (const item of st.earlyChunks) {
            pushChunkToStream(streamId, st, item.bytes, item.fin);
          }
          st.earlyChunks.length = 0;
        }
      },
      cancel() {
        activeStreams.delete(streamId);
        bridgePort?.postMessage({ type: 'ABORT', streamId });
      },
    });

    resolveHead?.(new Response(readable, { status, statusText, headers }));
    return;
  }

  if (msg.type === 'RES_BODY') {
    const bytes = msg.chunk
      ? new Uint8Array(msg.chunk, msg.offset || 0, msg.length ?? msg.chunk.byteLength)
      : null;
    if (!st.controller) {
      st.earlyChunks.push({ bytes, fin: !!msg.fin });
      return;
    }
    pushChunkToStream(msg.streamId, st, bytes, !!msg.fin);
    return;
  }

  if (msg.type === 'RES_ERROR') {
    const text = msg.message || 'Upstream error';
    if (st.resolveHead) {
      const resolveHead = st.resolveHead;
      st.resolveHead = null;
      activeStreams.delete(msg.streamId);
      resolveHead(
        new Response(text, {
          status: 502,
          statusText: 'Bad Gateway',
          headers: { 'content-type': 'text/plain; charset=utf-8' },
        })
      );
    } else if (st.controller) {
      activeStreams.delete(msg.streamId);
      try {
        st.controller.error(new Error(text));
      } catch {}
    }
  }
}

function pushChunkToStream(streamId, st, bytes, fin) {
  if (bytes && bytes.byteLength > 0) {
    let out = bytes;
    if (st.injectShim && !st.shimInjected) {
      st.shimInjected = true;
      out = spliceWsShimBytes(bytes);
    }
    try {
      st.controller.enqueue(out);
    } catch {
      activeStreams.delete(streamId);
      bridgePort?.postMessage({ type: 'ABORT', streamId });
      return;
    }
  }
  if (fin) {
    if (st.injectShim && !st.shimInjected) {
      st.shimInjected = true;
      try {
        st.controller.enqueue(WS_SHIM_TAG);
      } catch {}
    }
    activeStreams.delete(streamId);
    try {
      st.controller.close();
    } catch {}
  }
}

function attachPort(port) {
  if (bridgePort && bridgePort !== port) {
    try { bridgePort.close(); } catch {}
  }
  bridgePort = port;
  bridgePort.onmessage = handleBridgeMessage;
  bridgePort.postMessage({ type: 'BRIDGE_READY' });

  const waiters = bridgeWaiters;
  bridgeWaiters = [];
  for (const w of waiters) w.resolve(bridgePort);
}

self.addEventListener('message', (event) => {
  const data = event.data;
  if (!data || typeof data !== 'object') return;

  if (data.type === 'ATTACH_BRIDGE' && event.ports && event.ports[0]) {
    attachPort(event.ports[0]);
  } else if (data.type === 'DETACH_BRIDGE') {
    if (bridgePort) {
      try { bridgePort.close(); } catch {}
      bridgePort = null;
    }
    failAllStreams('Peer disconnected');
  }
});

async function ensureBridgePort() {
  if (bridgePort) return bridgePort;

  // Ask any open shell window to re-attach its live WebRTC bridge port
  const windowClients = await self.clients.matchAll({
    type: 'window',
    includeUncontrolled: true,
  });
  for (const client of windowClients) {
    client.postMessage({ type: 'REQUEST_BRIDGE_PORT' });
  }

  if (bridgePort) return bridgePort;

  return new Promise((resolve, reject) => {
    const waiter = { resolve, reject };
    const timer = setTimeout(() => {
      const idx = bridgeWaiters.indexOf(waiter);
      if (idx >= 0) bridgeWaiters.splice(idx, 1);
      reject(new Error('No active WebRTC tunnel connection'));
    }, 3000);
    waiter.resolve = (port) => {
      clearTimeout(timer);
      resolve(port);
    };
    bridgeWaiters.push(waiter);
  });
}

function sendRequestOverPort(port, request, url, method, bodyBuf) {
  const streamId = nextStreamId++;
  const headers = [];
  for (const [k, v] of request.headers.entries()) {
    headers.push([k, v]);
  }

  const canInjectShim =
    request.destination === 'iframe' || request.destination === 'document';

  const headPromise = new Promise((resolve, reject) => {
    activeStreams.set(streamId, {
      method,
      resolveHead: resolve,
      rejectHead: reject,
      controller: null,
      earlyChunks: [],
      canInjectShim,
      injectShim: false,
      shimInjected: false,
    });
  });

  const msg = {
    type: 'REQ',
    streamId,
    method,
    url: url.pathname + url.search,
    origin: url.origin,
    headers,
    body: bodyBuf,
  };

  if (bodyBuf) {
    port.postMessage(msg, [bodyBuf]);
  } else {
    port.postMessage(msg);
  }

  return headPromise;
}

function proxyFetch(request, url) {
  const method = request.method.toUpperCase();
  // Synchronous fast-path for GET/HEAD when bridgePort is already attached (zero microtask hops)
  if (bridgePort && (method === 'GET' || method === 'HEAD')) {
    return sendRequestOverPort(bridgePort, request, url, method, null);
  }

  return (async () => {
    let port;
    try {
      port = await ensureBridgePort();
    } catch (err) {
      return new Response(`p2p-localhost: ${err.message}`, {
        status: 503,
        statusText: 'Service Unavailable',
        headers: { 'content-type': 'text/plain; charset=utf-8' },
      });
    }

    let bodyBuf = null;
    if (method !== 'GET' && method !== 'HEAD') {
      try {
        const ab = await request.arrayBuffer();
        if (ab.byteLength > 0) bodyBuf = ab;
      } catch {
        bodyBuf = null;
      }
    }

    return sendRequestOverPort(port, request, url, method, bodyBuf);
  })();
}

self.addEventListener('fetch', (event) => {
  const req = event.request;
  const url = new URL(req.url);

  // Only intercept same-origin requests
  if (url.origin !== self.location.origin) return;

  // Never intercept static shell assets or the Service Worker script itself
  if (url.pathname === '/sw.js' || url.pathname.startsWith('/_p2p/')) return;

  // Top-level navigation to '/' serves the static viewer shell so it can bootstrap WebRTC.
  // The proxied app loads inside the full-bleed <iframe src="/"> (destination === 'iframe').
  if (req.mode === 'navigate' && req.destination === 'document' && url.pathname === '/') {
    return;
  }

  event.respondWith(proxyFetch(req, url));
});
