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

// One browser can have several share links open, and they all use this one worker. Every shell has an id (its link),
// and every page is remembered by the link it came from, so its requests go to the right computer.
const bridges = new Map(); // link -> MessagePort of its shell, the most recent last
const pages = new Map(); // client id -> link
const waiting = new Set(); // called when a bridge or a page turns up
let asked = null; // the first time this worker had to ask who is there
let nextStreamId = 1;
const activeStreams = new Map(); // streamId -> { port, resolveHead, rejectHead, controller, injectShim, shimInjected }

self.addEventListener('install', () => {
  self.skipWaiting();
});

self.addEventListener('activate', (event) => {
  event.waitUntil(self.clients.claim());
});

function failStreams(port, reason) {
  for (const [streamId, st] of activeStreams) {
    if (st.port !== port) continue;
    activeStreams.delete(streamId);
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
  const port = event.currentTarget;
  if (!msg || typeof msg !== 'object') return;

  if (msg.type === 'PING') {
    port.postMessage({ type: 'PONG', ts: msg.ts });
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
        port.postMessage({ type: 'ABORT', streamId });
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
      st.port.postMessage({ type: 'ABORT', streamId });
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

function attachBridge(link, port) {
  const before = bridges.get(link);
  if (before) {
    // Answers still on their way come in through the new port
    for (const st of activeStreams.values()) if (st.port === before) st.port = port;
    bridges.delete(link);
    try { before.close(); } catch {}
  }
  bridges.set(link, port);
  port.onmessage = handleBridgeMessage;
  port.postMessage({ type: 'BRIDGE_READY' });
  for (const check of [...waiting]) check();
}

function detachBridge(link, reason) {
  const port = bridges.get(link);
  if (!port) return;
  bridges.delete(link);
  try { port.close(); } catch {}
  failStreams(port, reason);
}

self.addEventListener('message', (event) => {
  const data = event.data;
  if (!data || typeof data !== 'object') return;
  const link = data.link || event.source?.id;

  if (data.type === 'ATTACH_BRIDGE' && event.ports && event.ports[0]) {
    attachBridge(link, event.ports[0]);
  } else if (data.type === 'DETACH_BRIDGE') {
    detachBridge(link, 'Peer disconnected');
  } else if (data.type === 'PAGE_OF' && event.source) {
    pages.set(event.source.id, link);
    for (const check of [...waiting]) check();
  }
});

/**
 * Which link a request belongs to. A page's requests carry its client id, and so does the navigation that leaves it,
 * which is how the next page inherits the link. The very first page has no predecessor: the shell puts its id in the
 * referrer for that one.
 */
function linkOf(event) {
  let link = pages.get(event.clientId);
  if (!link && event.request.mode === 'navigate' && event.request.referrer) {
    link = new URL(event.request.referrer).searchParams.get('p2p');
  }
  if (link && event.resultingClientId) pages.set(event.resultingClientId, link);
  return link;
}

/** Shells answer with their bridge unless we have it, pages with the link they belong to. */
async function askWindows() {
  const windows = await self.clients.matchAll({ type: 'window', includeUncontrolled: true });
  for (const client of windows) client.postMessage({ type: 'REQUEST_BRIDGE_PORT', have: [...bridges.keys()] });
}

/** For when the bridge isn't at hand: the browser restarted this worker, or the page is one we can't place. */
async function findBridge(event) {
  const find = () => {
    const link = linkOf(event);
    if (link) return bridges.get(link);
    // Unknown, such as a request from a Web Worker. With one link open there is no doubt; otherwise the newest is the
    // best guess, once everyone had a moment to answer.
    return asked === 'answered' ? [...bridges.values()].at(-1) : null;
  };
  const now = find();
  if (now) return now;

  return new Promise((resolve, reject) => {
    const check = () => {
      const port = find();
      if (!port) return;
      waiting.delete(check);
      clearTimeout(timer);
      resolve(port);
    };
    const timer = setTimeout(() => {
      waiting.delete(check);
      reject(new Error('No active WebRTC tunnel connection'));
    }, 3000);
    waiting.add(check);
    askWindows();
    if (!asked) {
      asked = 'waiting';
      setTimeout(() => {
        asked = 'answered';
        for (const c of [...waiting]) c();
      }, 250);
    }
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
      port,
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

function proxyFetch(event, url) {
  const { request } = event;
  const method = request.method.toUpperCase();
  // Synchronous fast-path for GET/HEAD when the bridge is already attached (zero microtask hops)
  const attached = bridges.get(linkOf(event));
  if (attached && (method === 'GET' || method === 'HEAD')) {
    return sendRequestOverPort(attached, request, url, method, null);
  }

  return (async () => {
    let port;
    try {
      port = attached || (await findBridge(event));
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

  event.respondWith(proxyFetch(event, url));
});
