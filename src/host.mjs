/**
 * p2p-localhost Host Engine
 *
 * Bridges incoming WebRTC DataChannel connections directly to http://127.0.0.1:<targetPort>
 * (and ws://127.0.0.1:<targetPort>) with:
 *  - Multi-peer support (multiple viewers/tabs on one share URL)
 *  - Fair round-robin chunk scheduling with SCTP bufferedAmount backpressure
 *  - Streaming HTTP responses (SSE / chunked / large binary files with zero full-body buffering)
 *  - Streaming request bodies & stream abort propagation
 *  - Native WebSocket tunneling
 *  - Automatic encrypted signaling (public MQTT-over-WSS or custom WS) AND zero-relay manual SDP mode
 */

import http from 'node:http';
import ndc from 'node-datachannel';
import {
  FrameType,
  Flags,
  HOP_BY_HOP_HEADERS,
  NULL_BODY_STATUSES,
  encodeFrame,
  encodeJsonFrame,
  decodeFrame,
  decodeJsonPayload,
  computeChunkSize,
} from '../viewer/_p2p/protocol.js';
import { randomToken, compressJson, decompressJson } from '../viewer/_p2p/crypto.js';
import { connectSignaling } from '../viewer/_p2p/signaling.js';

const { PeerConnection, setSctpSettings, cleanup } = ndc;

const DEFAULT_ICE_SERVERS = [
  'stun:stun.cloudflare.com:3478',
  'stun:stun.l.google.com:19302',
  'stun:stun1.l.google.com:19302',
];

const DC_HIGH_WATER = 3 * 1024 * 1024; // 3 MiB
const DC_LOW_WATER = 1 * 1024 * 1024; // 1 MiB
const STREAM_QUEUE_LIMIT = 32; // max queued frames per stream before pausing upstream res

let sctpConfigured = false;
function configureNativeWebRtc() {
  if (sctpConfigured) return;
  sctpConfigured = true;
  try {
    setSctpSettings({
      recvBufferSize: 8 * 1024 * 1024,
      sendBufferSize: 8 * 1024 * 1024,
      maxChunksOnQueue: 8192,
      initialCongestionWindow: 128,
      maxBurst: 128,
      delayedSackTime: 1,
    });
  } catch {
    // Non-fatal if platform defaults apply.
  }
}

export function cleanupWebRtc() {
  try { cleanup(); } catch {}
}

/**
 * Rewrite Location header pointing to localhost:<targetPort> into a relative path
 * so redirects stay inside the browser Service Worker origin.
 */
export function rewriteLocationHeader(location, targetHost, targetPort) {
  if (!location) return location;
  try {
    const u = new URL(location);
    const isLocalHost =
      u.hostname === 'localhost' ||
      u.hostname === '127.0.0.1' ||
      u.hostname === targetHost;
    const effectivePort = u.port || (u.protocol === 'https:' ? '443' : '80');
    if (isLocalHost && String(effectivePort) === String(targetPort)) {
      return `${u.pathname}${u.search}${u.hash}`;
    }
  } catch {
    // Already relative
  }
  return location;
}

/**
 * Remove frame-ancestors directive from CSP so the proxied app renders cleanly
 * inside the full-bleed same-origin shell iframe.
 */
export function sanitizeCspForIframe(csp) {
  if (!csp) return csp;
  return csp
    .split(';')
    .map((d) => d.trim())
    .filter((d) => d && !/^frame-ancestors\b/i.test(d))
    .join('; ');
}

/**
 * Manages one connected browser peer's DataChannel and its multiplexed HTTP + WS streams.
 */
class PeerTunnelSession {
  constructor({
    peerId,
    pc,
    dc,
    targetHost,
    targetPort,
    httpAgent,
    chunkSizeCap,
    onLog,
    onClose,
  }) {
    this.peerId = peerId;
    this.pc = pc;
    this.dc = dc;
    this.targetHost = targetHost;
    this.targetPort = targetPort;
    this.httpAgent = httpAgent;
    this.chunkSizeCap = chunkSizeCap;
    this.onLog = onLog;
    this.onClose = onClose;

    this.closed = false;
    this.chunkSize = computeChunkSize(dc.maxMessageSize?.() || 65536, chunkSizeCap);
    this.httpStreams = new Map(); // streamId -> { req, res, queue, paused, aborted, method, url, startedAt }
    this.wsStreams = new Map(); // streamId -> WebSocket
    this.controlQueue = [];
    this.activeQueueIds = [];
    this.queuedIdSet = new Set();
    this.pumpTimer = null;

    this.stats = {
      requests: 0,
      bytesIn: 0,
      bytesOut: 0,
    };

    try {
      dc.setBufferedAmountLowThreshold(DC_LOW_WATER);
    } catch {}

    dc.onBufferedAmountLow(() => {
      try {
        this.pump();
      } catch {}
    });

    dc.onMessage((msg) => {
      try {
        const bytes =
          msg instanceof Uint8Array
            ? msg
            : typeof msg === 'string'
              ? Buffer.from(msg)
              : new Uint8Array(msg);
        this.stats.bytesIn += bytes.byteLength;
        this.handleFrame(bytes);
      } catch (err) {
        this.onLog?.(`frame error [${peerId}]: ${err.message}`);
      }
    });

    dc.onClosed(() => {
      this.close();
    });

    dc.onError((err) => {
      this.onLog?.(`datachannel error [${peerId}]: ${err}`);
      this.close();
    });

    // Send HELLO with negotiated chunk size
    this.enqueueControl(
      encodeJsonFrame(FrameType.HELLO, 0, {
        version: 1,
        chunkSize: this.chunkSize,
        targetPort: this.targetPort,
      })
    );
  }

  enqueueControl(frame) {
    if (this.closed) return;
    this.controlQueue.push(frame);
    this.pump();
  }

  enqueueStreamFrame(streamId, frame) {
    if (this.closed) return;
    const stream = this.httpStreams.get(streamId);
    if (!stream || stream.aborted) return;
    stream.queue.push(frame);
    if (!this.queuedIdSet.has(streamId)) {
      this.queuedIdSet.add(streamId);
      this.activeQueueIds.push(streamId);
    }
    if (stream.res && !stream.paused && stream.queue.length >= STREAM_QUEUE_LIMIT) {
      stream.paused = true;
      stream.res.pause();
    }
    this.pump();
  }

  pump() {
    if (this.closed || !this.dc.isOpen()) return;

    while (this.dc.bufferedAmount() < DC_HIGH_WATER) {
      let frame = null;

      if (this.controlQueue.length > 0) {
        frame = this.controlQueue.shift();
      } else if (this.activeQueueIds.length > 0) {
        const streamId = this.activeQueueIds.shift();
        const stream = this.httpStreams.get(streamId);
        if (!stream || stream.aborted || stream.queue.length === 0) {
          this.queuedIdSet.delete(streamId);
          continue;
        }
        frame = stream.queue.shift();
        if (stream.queue.length > 0) {
          this.activeQueueIds.push(streamId);
        } else {
          this.queuedIdSet.delete(streamId);
          if (stream.ended) {
            this.httpStreams.delete(streamId);
          }
        }
        if (stream.paused && stream.res && stream.queue.length <= STREAM_QUEUE_LIMIT >> 1) {
          stream.paused = false;
          stream.res.resume();
        }
      } else {
        break;
      }

      if (frame) {
        try {
          this.dc.sendMessageBinary(frame);
          this.stats.bytesOut += frame.byteLength;
        } catch (err) {
          this.onLog?.(`send error [${this.peerId}]: ${err.message}`);
          this.close();
          return;
        }
      }
    }

    // Safety poll ONLY when backpressured so a missed threshold edge never stalls a stream.
    const hasPending = this.controlQueue.length > 0 || this.activeQueueIds.length > 0;
    if (hasPending && !this.pumpTimer) {
      this.pumpTimer = setTimeout(() => {
        this.pumpTimer = null;
        this.pump();
      }, 4);
      if (this.pumpTimer.unref) this.pumpTimer.unref();
    } else if (!hasPending && this.pumpTimer) {
      clearTimeout(this.pumpTimer);
      this.pumpTimer = null;
    }
  }

  handleFrame(bytes) {
    const { type, flags, meta, streamId, payload } = decodeFrame(bytes);

    switch (type) {
      case FrameType.REQ_HEAD:
        this.handleHttpReqHead(streamId, decodeJsonPayload(payload), (flags & Flags.FIN) !== 0);
        break;
      case FrameType.REQ_BODY:
        this.handleHttpReqBody(streamId, payload, (flags & Flags.FIN) !== 0);
        break;
      case FrameType.REQ_ABORT:
        this.abortHttpStream(streamId);
        break;
      case FrameType.WS_OPEN:
        this.handleWsOpen(streamId, decodeJsonPayload(payload));
        break;
      case FrameType.WS_MSG:
        this.handleWsMsg(streamId, payload, (flags & Flags.BINARY) !== 0, (flags & Flags.FIN) !== 0);
        break;
      case FrameType.WS_CLOSE:
        this.handleWsClose(streamId, meta, payload);
        break;
      case FrameType.PING:
        this.enqueueControl(encodeFrame(FrameType.PONG, 0, payload));
        break;
      default:
        break;
    }
  }

  handleHttpReqHead(streamId, reqMeta, fin) {
    this.stats.requests++;
    const startedAt = performance.now();
    const method = (reqMeta.method || 'GET').toUpperCase();
    const path = reqMeta.url || '/';
    const viewerOrigin = reqMeta.origin || null;

    const headers = {};
    const localOrigin = `http://localhost:${this.targetPort}`;

    if (Array.isArray(reqMeta.headers)) {
      for (const [rawKey, rawVal] of reqMeta.headers) {
        const key = String(rawKey).toLowerCase();
        if (HOP_BY_HOP_HEADERS.has(key) || key === 'host' || key === 'accept-encoding') {
          continue;
        }
        let val = String(rawVal);
        if ((key === 'origin' || key === 'referer') && viewerOrigin && val.startsWith(viewerOrigin)) {
          val = localOrigin + val.slice(viewerOrigin.length);
        }
        if (headers[key] !== undefined) {
          headers[key] = Array.isArray(headers[key]) ? [...headers[key], val] : [headers[key], val];
        } else {
          headers[key] = val;
        }
      }
    }

    headers['host'] = `localhost:${this.targetPort}`;
    headers['accept-encoding'] = 'identity';

    const stream = {
      req: null,
      res: null,
      queue: [],
      paused: false,
      aborted: false,
      ended: false,
      method,
      path,
      startedAt,
    };
    this.httpStreams.set(streamId, stream);

    const upstreamReq = http.request(
      {
        hostname: this.targetHost,
        port: this.targetPort,
        path,
        method,
        headers,
        agent: this.httpAgent,
      },
      (upstreamRes) => {
        if (stream.aborted || this.closed) {
          upstreamRes.destroy();
          return;
        }
        stream.res = upstreamRes;

        const outHeaders = [];
        const rawHeaders = upstreamRes.rawHeaders || [];
        for (let i = 0; i < rawHeaders.length; i += 2) {
          const name = rawHeaders[i];
          const val = rawHeaders[i + 1];
          const lower = name.toLowerCase();
          if (HOP_BY_HOP_HEADERS.has(lower) || lower === 'x-frame-options') {
            continue;
          }
          if (lower === 'location') {
            outHeaders.push([name, rewriteLocationHeader(val, this.targetHost, this.targetPort)]);
          } else if (lower === 'content-security-policy') {
            const sanitized = sanitizeCspForIframe(val);
            if (sanitized) outHeaders.push([name, sanitized]);
          } else {
            outHeaders.push([name, val]);
          }
        }

        const status = upstreamRes.statusCode || 200;
        const statusText = upstreamRes.statusMessage || '';
        const noBody = method === 'HEAD' || NULL_BODY_STATUSES.has(status);

        this.enqueueControl(
          encodeJsonFrame(
            FrameType.RES_HEAD,
            streamId,
            { status, statusText, headers: outHeaders },
            noBody ? Flags.FIN : Flags.NONE
          )
        );

        const elapsedMs = (performance.now() - startedAt).toFixed(1);
        this.onLog?.(`${method} ${path} -> ${status} (${elapsedMs}ms)`);

        if (noBody) {
          stream.ended = true;
          upstreamRes.resume();
          this.httpStreams.delete(streamId);
          return;
        }

        upstreamRes.on('data', (chunk) => {
          if (stream.aborted || this.closed) return;
          const bytes = chunk instanceof Uint8Array ? chunk : new Uint8Array(chunk);
          if (bytes.byteLength <= this.chunkSize) {
            this.enqueueStreamFrame(
              streamId,
              encodeFrame(FrameType.RES_BODY, streamId, bytes, Flags.NONE)
            );
          } else {
            for (let off = 0; off < bytes.byteLength; off += this.chunkSize) {
              const slice = bytes.subarray(off, Math.min(off + this.chunkSize, bytes.byteLength));
              this.enqueueStreamFrame(
                streamId,
                encodeFrame(FrameType.RES_BODY, streamId, slice, Flags.NONE)
              );
            }
          }
        });

        upstreamRes.on('end', () => {
          if (stream.aborted || this.closed) return;
          stream.ended = true;
          this.enqueueStreamFrame(streamId, encodeFrame(FrameType.RES_BODY, streamId, null, Flags.FIN));
        });

        upstreamRes.on('error', (err) => {
          if (stream.aborted || this.closed) return;
          stream.ended = true;
          this.enqueueControl(
            encodeJsonFrame(FrameType.RES_ERROR, streamId, {
              code: err.code || 'UPSTREAM_ERROR',
              message: err.message,
            })
          );
          this.httpStreams.delete(streamId);
        });
      }
    );

    stream.req = upstreamReq;

    upstreamReq.on('error', (err) => {
      if (stream.aborted || this.closed) return;
      stream.ended = true;
      this.onLog?.(`${method} ${path} -> 502 (${err.code || err.message})`);
      this.enqueueControl(
        encodeJsonFrame(FrameType.RES_ERROR, streamId, {
          code: err.code || 'ECONNREFUSED',
          message: `Failed to reach http://${this.targetHost}:${this.targetPort}${path}: ${err.message}`,
        })
      );
      this.httpStreams.delete(streamId);
    });

    if (fin) {
      upstreamReq.end();
    }
  }

  handleHttpReqBody(streamId, payload, fin) {
    const stream = this.httpStreams.get(streamId);
    if (!stream || stream.aborted || !stream.req) return;
    if (payload.byteLength > 0) {
      stream.req.write(Buffer.from(payload.buffer, payload.byteOffset, payload.byteLength));
    }
    if (fin) {
      stream.req.end();
    }
  }

  abortHttpStream(streamId) {
    const stream = this.httpStreams.get(streamId);
    if (!stream) return;
    stream.aborted = true;
    stream.queue.length = 0;
    try { stream.req?.destroy(); } catch {}
    try { stream.res?.destroy(); } catch {}
    this.httpStreams.delete(streamId);
  }

  handleWsOpen(streamId, meta) {
    const path = meta?.path || '/';
    const protocols = Array.isArray(meta?.protocols) && meta.protocols.length ? meta.protocols : undefined;
    const url = `ws://${this.targetHost}:${this.targetPort}${path}`;

    let ws;
    try {
      ws = protocols ? new WebSocket(url, protocols) : new WebSocket(url);
    } catch (err) {
      this.enqueueControl(
        encodeFrame(FrameType.WS_CLOSE, streamId, Buffer.from(err.message), Flags.FIN, 1006)
      );
      return;
    }

    ws.binaryType = 'arraybuffer';
    const entry = { ws, pendingBinary: [], pendingText: [] };
    this.wsStreams.set(streamId, entry);

    ws.onopen = () => {
      if (this.closed) {
        try { ws.close(); } catch {}
        return;
      }
      this.enqueueControl(
        encodeJsonFrame(FrameType.WS_OPENED, streamId, { protocol: ws.protocol || '' })
      );
      this.onLog?.(`WS ${path} -> connected`);
    };

    ws.onmessage = (ev) => {
      if (this.closed) return;
      const isBinary = typeof ev.data !== 'string';
      const bytes = isBinary ? new Uint8Array(ev.data) : Buffer.from(ev.data, 'utf8');
      if (bytes.byteLength === 0) {
        this.enqueueControl(
          encodeFrame(FrameType.WS_MSG, streamId, null, Flags.FIN | (isBinary ? Flags.BINARY : 0))
        );
        return;
      }
      for (let off = 0; off < bytes.byteLength; off += this.chunkSize) {
        const end = Math.min(off + this.chunkSize, bytes.byteLength);
        const isLast = end >= bytes.byteLength;
        const flags = (isLast ? Flags.FIN : 0) | (isBinary ? Flags.BINARY : 0);
        this.enqueueControl(
          encodeFrame(FrameType.WS_MSG, streamId, bytes.subarray(off, end), flags)
        );
      }
    };

    ws.onclose = (ev) => {
      this.wsStreams.delete(streamId);
      if (this.closed) return;
      const code = ev.code >= 1000 && ev.code <= 4999 ? ev.code : 1000;
      const reason = ev.reason ? Buffer.from(ev.reason, 'utf8') : null;
      this.enqueueControl(encodeFrame(FrameType.WS_CLOSE, streamId, reason, Flags.FIN, code));
    };

    ws.onerror = () => {
      // onclose will follow or handle cleanup
    };
  }

  handleWsMsg(streamId, payload, isBinary, fin) {
    const entry = this.wsStreams.get(streamId);
    if (!entry || entry.ws.readyState !== 1) return;
    const copy = new Uint8Array(payload.byteLength);
    copy.set(payload);

    if (isBinary) {
      entry.pendingBinary.push(copy);
      if (fin) {
        const full = Buffer.concat(entry.pendingBinary);
        entry.pendingBinary.length = 0;
        entry.ws.send(full);
      }
    } else {
      entry.pendingText.push(copy);
      if (fin) {
        const full = Buffer.concat(entry.pendingText).toString('utf8');
        entry.pendingText.length = 0;
        entry.ws.send(full);
      }
    }
  }

  handleWsClose(streamId, code, payload) {
    const entry = this.wsStreams.get(streamId);
    if (!entry) return;
    this.wsStreams.delete(streamId);
    const reason = payload && payload.byteLength ? Buffer.from(payload).toString('utf8') : undefined;
    try {
      const safeCode = code >= 1000 && code <= 4999 && code !== 1005 && code !== 1006 ? code : 1000;
      entry.ws.close(safeCode, reason);
    } catch {}
  }

  close() {
    if (this.closed) return;
    this.closed = true;
    if (this.pumpTimer) {
      clearTimeout(this.pumpTimer);
      this.pumpTimer = null;
    }
    for (const [, s] of this.httpStreams) {
      s.aborted = true;
      try { s.req?.destroy(); } catch {}
      try { s.res?.destroy(); } catch {}
    }
    this.httpStreams.clear();
    for (const [, entry] of this.wsStreams) {
      try { entry.ws.close(); } catch {}
    }
    this.wsStreams.clear();
    try { this.dc.close(); } catch {}
    try { this.pc.close(); } catch {}
    this.onClose?.(this.peerId);
  }
}

/**
 * Start a multi-peer p2p-localhost host using encrypted signaling (public MQTT-WSS or custom WS).
 */
export async function startHost({
  targetHost = '127.0.0.1',
  targetPort,
  room = randomToken(9),
  key = randomToken(32),
  signalUrl = null,
  iceServers = DEFAULT_ICE_SERVERS,
  chunkSizeCap = 65536,
  onLog = () => {},
  onPeerConnect = () => {},
  onPeerDisconnect = () => {},
}) {
  configureNativeWebRtc();

  const httpAgent = new http.Agent({
    keepAlive: true,
    maxSockets: 64,
    keepAliveMsecs: 30000,
  });

  const peers = new Map(); // peerId -> { pc, session, remoteSet, pendingCandidates }
  const earlyCandidates = new Map(); // peerId -> candidate[] arriving before offer
  let closed = false;

  const signaling = await connectSignaling({
    room,
    keyBase64Url: key,
    subscribeChannel: 'host',
    signalUrl,
    autoReconnect: true,
    onMessage: (msg) => {
      if (closed || !msg || !msg.peerId) return;
      if (msg.type === 'offer') {
        handleOffer(msg.peerId, msg.sdp);
      } else if (msg.type === 'candidate' && msg.candidate) {
        const entry = peers.get(msg.peerId);
        if (!entry) {
          let list = earlyCandidates.get(msg.peerId);
          if (!list) {
            list = [];
            earlyCandidates.set(msg.peerId, list);
          }
          if (list.length < 64) list.push(msg);
          return;
        }
        if (entry.remoteSet) {
          try { entry.pc.addRemoteCandidate(msg.candidate, msg.mid || '0'); } catch {}
        } else {
          entry.pendingCandidates.push(msg);
        }
      }
    },
  });

  function handleOffer(peerId, offerSdp) {
    // Ignore duplicate resent offers once we already accepted this peerId's offer
    const existing = peers.get(peerId);
    if (existing) {
      // Re-send answer & gathered candidates in case a broker dropped the first reply
      if (existing.answerSdp) {
        signaling.send(`peer/${peerId}`, { type: 'answer', peerId, sdp: existing.answerSdp }).catch(() => {});
        for (const c of existing.localCandidates) {
          signaling.send(`peer/${peerId}`, { type: 'candidate', peerId, candidate: c.candidate, mid: c.mid }).catch(() => {});
        }
      }
      return;
    }

    const pc = new PeerConnection(`host-${peerId}`, {
      iceServers,
      enableIceTcp: true,
      maxMessageSize: 262144,
    });

    const preBuffered = earlyCandidates.get(peerId) || [];
    earlyCandidates.delete(peerId);

    const entry = {
      pc,
      session: null,
      remoteSet: false,
      answerSdp: null,
      localCandidates: [],
      pendingCandidates: preBuffered,
    };
    peers.set(peerId, entry);

    pc.onLocalDescription((sdp, type) => {
      try {
        if (type === 'answer' && !closed) {
          entry.answerSdp = sdp;
          signaling.send(`peer/${peerId}`, { type: 'answer', peerId, sdp }).catch(() => {});
        }
      } catch {}
    });

    pc.onLocalCandidate((candidate, mid) => {
      try {
        if (candidate && !closed) {
          entry.localCandidates.push({ candidate, mid });
          signaling
            .send(`peer/${peerId}`, { type: 'candidate', peerId, candidate, mid })
            .catch(() => {});
        }
      } catch {}
    });

    pc.onDataChannel((dc) => {
      try {
        const attach = () => {
          if (entry.session || closed) return;
          const pair = (() => {
            try { return pc.getSelectedCandidatePair(); } catch { return null; }
          })();
          entry.session = new PeerTunnelSession({
            peerId,
            pc,
            dc,
            targetHost,
            targetPort,
            httpAgent,
            chunkSizeCap,
            onLog,
            onClose: (id) => {
              peers.delete(id);
              onPeerDisconnect(id);
            },
          });
          onPeerConnect(peerId, {
            chunkSize: entry.session.chunkSize,
            candidatePair: pair,
          });
        };
        if (dc.isOpen()) {
          attach();
        } else {
          dc.onOpen(attach);
        }
      } catch (err) {
        onLog(`onDataChannel error: ${err.message}`);
      }
    });

    pc.onStateChange((state) => {
      if (state === 'failed' || state === 'closed') {
        if (!entry.session && state === 'failed') {
          onLog(`peer ${peerId} ICE failed (likely symmetric NAT or UDP disabled in browser)`);
        }
        entry.session?.close();
        peers.delete(peerId);
      }
    });

    try {
      pc.setRemoteDescription(offerSdp, 'offer');
      entry.remoteSet = true;
      for (const c of entry.pendingCandidates) {
        try { pc.addRemoteCandidate(c.candidate, c.mid || '0'); } catch {}
      }
      entry.pendingCandidates.length = 0;
    } catch (err) {
      onLog(`setRemoteDescription failed [${peerId}]: ${err.message}`);
      try { pc.close(); } catch {}
      peers.delete(peerId);
    }
  }

  return {
    room,
    key,
    transport: signaling.transport,
    getStats() {
      let requests = 0;
      let bytesIn = 0;
      let bytesOut = 0;
      for (const [, p] of peers) {
        if (p.session) {
          requests += p.session.stats.requests;
          bytesIn += p.session.stats.bytesIn;
          bytesOut += p.session.stats.bytesOut;
        }
      }
      return { activePeers: peers.size, requests, bytesIn, bytesOut };
    },
    buildShareUrl(viewerBaseUrl) {
      const base = viewerBaseUrl.replace(/#.*$/, '');
      const params = new URLSearchParams({ r: room, k: key });
      if (signalUrl) params.set('s', signalUrl);
      return `${base}#${params.toString()}`;
    },
    close() {
      if (closed) return;
      closed = true;
      signaling.close();
      for (const [, p] of peers) {
        p.session?.close();
        try { p.pc.close(); } catch {}
      }
      peers.clear();
      httpAgent.destroy();
    },
  };
}

/**
 * Start a 100% zero-relay manual copy-paste SDP host (no external signaling or STUN required).
 * Returns { offerCode, buildShareUrl(viewerBaseUrl), acceptAnswer(answerCode), close() }.
 */
export async function startManualHost({
  targetHost = '127.0.0.1',
  targetPort,
  iceServers = [],
  chunkSizeCap = 65536,
  gatherTimeoutMs = 1200,
  onLog = () => {},
  onPeerConnect = () => {},
  onPeerDisconnect = () => {},
}) {
  configureNativeWebRtc();

  const httpAgent = new http.Agent({
    keepAlive: true,
    maxSockets: 64,
    keepAliveMsecs: 30000,
  });

  const peerId = 'manual-1';
  const pc = new PeerConnection(`host-${peerId}`, {
    iceServers,
    maxMessageSize: 262144,
  });

  let session = null;
  const dc = pc.createDataChannel('p2p-localhost', { ordered: true });

  // Wait for ICE gathering to bundle all candidates into localDescription().
  await new Promise((resolve) => {
    let done = false;
    const finish = () => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      resolve();
    };
    const timer = setTimeout(finish, gatherTimeoutMs);
    pc.onGatheringStateChange((state) => {
      if (state === 'complete') finish();
    });
  });

  const localDesc = pc.localDescription();
  if (!localDesc?.sdp) {
    pc.close();
    throw new Error('Failed to generate local SDP offer');
  }

  const offerCode = await compressJson({ t: 'o', s: localDesc.sdp });

  const openPromise = new Promise((resolve, reject) => {
    dc.onOpen(() => {
      session = new PeerTunnelSession({
        peerId,
        pc,
        dc,
        targetHost,
        targetPort,
        httpAgent,
        chunkSizeCap,
        onLog,
        onClose: (id) => onPeerDisconnect(id),
      });
      onPeerConnect(peerId, { chunkSize: session.chunkSize });
      resolve(session);
    });
    dc.onError((err) => reject(new Error(String(err))));
  });

  return {
    offerCode,
    buildShareUrl(viewerBaseUrl) {
      const base = viewerBaseUrl.replace(/#.*$/, '');
      return `${base}#m=${offerCode}`;
    },
    async acceptAnswer(answerCode) {
      const parsed = await decompressJson(answerCode);
      if (!parsed || parsed.t !== 'a' || !parsed.s) {
        throw new Error('Invalid answer code');
      }
      pc.setRemoteDescription(parsed.s, 'answer');
      return openPromise;
    },
    getStats() {
      return session
        ? { activePeers: 1, ...session.stats }
        : { activePeers: 0, requests: 0, bytesIn: 0, bytesOut: 0 };
    },
    close() {
      session?.close();
      try { pc.close(); } catch {}
      httpAgent.destroy();
    },
  };
}
