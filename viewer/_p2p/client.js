/**
 * p2p-localhost Browser Shell Client
 *
 * Establishes the direct WebRTC DataChannel to the host CLI, registers `/sw.js`,
 * attaches the MessageChannel bridge, handles backpressured request uploads and
 * WebSocket tunneling, and reveals the full-bleed proxied app iframe.
 */

import {
  FrameType,
  Flags,
  DEFAULT_CHUNK_SIZE,
  encodeFrame,
  encodeJsonFrame,
  encodeFullFrame,
  decodeFrame,
  decodeJsonPayload,
  encodePingPayload,
  decodePingPayload,
} from './protocol.js';
import { randomToken, compressJson, decompressJson, toBase64Url, fromBase64Url } from './crypto.js';
import { connectSignaling } from './signaling.js';

const DEFAULT_ICE_SERVERS = [
  { urls: 'stun:stun.cloudflare.com:3478' },
  { urls: 'stun:stun.l.google.com:19302' },
  { urls: 'stun:stun1.l.google.com:19302' },
];

const DC_HIGH_WATER = 2 * 1024 * 1024; // 2 MiB
const DC_LOW_WATER = 512 * 1024; // 512 KiB

const els = {
  screen: document.getElementById('connect-screen'),
  spinner: document.querySelector('.spinner'),
  status: document.getElementById('status-text'),
  detail: document.getElementById('detail-text'),
  manualBox: document.getElementById('manual-box'),
  answerOutput: document.getElementById('answer-output'),
  copyBtn: document.getElementById('copy-answer-btn'),
  appFrame: document.getElementById('app-frame'),
  disconnectBar: document.getElementById('disconnect-bar'),
  reconnectBtn: document.getElementById('reconnect-btn'),
};

function setStatus(title, detail = '', { busy = true } = {}) {
  if (els.status) els.status.textContent = title;
  if (els.detail) els.detail.textContent = detail;
  if (els.spinner) els.spinner.hidden = !busy;
}

function parseHashConfig() {
  const raw = window.location.hash.replace(/^#/, '');
  const params = new URLSearchParams(raw);
  if (params.has('m')) {
    return { mode: 'manual', offerCode: params.get('m') };
  }
  if (params.has('r') && params.has('k')) {
    let turn = null;
    if (params.has('t')) {
      try {
        turn = JSON.parse(new TextDecoder().decode(fromBase64Url(params.get('t'))));
      } catch {
        turn = null;
      }
    }
    return {
      mode: 'auto',
      room: params.get('r'),
      key: params.get('k'),
      signalUrl: params.get('s') || null,
      turn,
    };
  }
  return { mode: 'empty' };
}

/**
 * How the host recognises this browser after a reload, so whoever signed in stays signed in. Different for every link,
 * and only ever sent through the peer connection: everyone with the link can read the signaling.
 */
async function guestId(link) {
  const KEY = 'p2p-localhost-guest';
  let secret = null;
  try {
    secret = window.localStorage.getItem(KEY);
    if (!secret) window.localStorage.setItem(KEY, (secret = randomToken(32)));
  } catch {
    secret ||= randomToken(32); // Storage is blocked: recognised until the next reload
  }
  const hash = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(`${secret} ${link}`));
  return toBase64Url(new Uint8Array(hash));
}

async function registerServiceWorker() {
  if (!('serviceWorker' in navigator)) {
    throw new Error('Service Workers are unavailable. Open this viewer over HTTPS or localhost.');
  }

  const reg = await navigator.serviceWorker.register('/sw.js', { scope: '/' });
  await navigator.serviceWorker.ready;

  // Ensure this page is controlled (clients.claim() fires controllerchange on first visit)
  if (!navigator.serviceWorker.controller) {
    await new Promise((resolve) => {
      const done = () => {
        navigator.serviceWorker.removeEventListener('controllerchange', done);
        resolve();
      };
      navigator.serviceWorker.addEventListener('controllerchange', done);
      if (reg.active) {
        // Fallback if already active & claimed before listener registered
        setTimeout(done, 150);
      }
    });
  }

  return reg;
}

class TunnelClient {
  constructor() {
    this.id = randomToken(8); // tells sw.js our pages apart from those of other links open in this browser
    this.pc = null;
    this.dc = null;
    this.bulkDc = null;
    this.signaling = null;
    this.swPort = null;
    this.swWorker = null;
    this.chunkSize = DEFAULT_CHUNK_SIZE;
    this.state = 'idle';
    this.transport = null;
    this.rttMs = null;
    this.pendingPings = new Map();
    this.wsPorts = new Map(); // streamId -> { port, binaryChunks, textChunks }
    this.nextWsStreamId = 0x80000001; // High bit set so WS IDs never collide with SW HTTP IDs
    this.heartbeatTimer = null;
    this.stats = {
      requests: 0,
      bytesSent: 0,
      bytesReceived: 0,
    };
  }

  async attachSwBridge(reg) {
    const target = navigator.serviceWorker.controller || reg.active;
    if (!target) throw new Error('Service Worker failed to activate');
    this.swWorker = target;

    return new Promise((resolve, reject) => {
      const mc = new MessageChannel();
      const timer = setTimeout(() => reject(new Error('Service Worker bridge timeout')), 5000);

      mc.port1.onmessage = (ev) => {
        const msg = ev.data;
        if (!msg) return;
        if (msg.type === 'BRIDGE_READY') {
          clearTimeout(timer);
          this.swPort = mc.port1;
          resolve();
          return;
        }
        this.handleSwMessage(msg);
      };

      target.postMessage({ type: 'ATTACH_BRIDGE', link: this.id }, [mc.port2]);
    });
  }

  sendOnChannelSyncOrAsync(ch, frame) {
    if (!ch || ch.readyState !== 'open') {
      throw new Error('DataChannel is not open');
    }
    if (ch.bufferedAmount <= DC_HIGH_WATER) {
      ch.send(frame);
      this.stats.bytesSent += frame.byteLength;
      return null;
    }
    return this.sendOnChannel(ch, frame);
  }

  async sendOnChannel(ch, frame) {
    if (!ch || ch.readyState !== 'open') {
      throw new Error('DataChannel is not open');
    }
    while (ch.bufferedAmount > DC_HIGH_WATER) {
      await new Promise((resolve) => {
        const onLow = () => {
          ch?.removeEventListener('bufferedamountlow', onLow);
          clearTimeout(t);
          resolve();
        };
        const t = setTimeout(onLow, 2);
        ch.addEventListener('bufferedamountlow', onLow, { once: true });
      });
      if (!ch || ch.readyState !== 'open') {
        throw new Error('DataChannel closed during backpressure');
      }
    }
    ch.send(frame);
    this.stats.bytesSent += frame.byteLength;
  }

  sendBinarySyncOrAsync(frame) {
    return this.sendOnChannelSyncOrAsync(this.dc, frame);
  }

  sendBinary(frame) {
    return this.sendOnChannel(this.dc, frame);
  }

  getBulkChannel() {
    return this.bulkDc && this.bulkDc.readyState === 'open' ? this.bulkDc : this.dc;
  }

  handleSwMessage(msg) {
    if (msg.type === 'REQ') {
      this.stats.requests++;
      try {
        const maybePromise = this.forwardHttpRequest(msg);
        if (maybePromise) {
          maybePromise.catch(() => {
            this.swPort?.postMessage({
              type: 'RES_ERROR',
              streamId: msg.streamId,
              message: 'Peer connection closed',
            });
          });
        }
      } catch {
        this.swPort?.postMessage({
          type: 'RES_ERROR',
          streamId: msg.streamId,
          message: 'Peer connection closed',
        });
      }
    } else if (msg.type === 'ABORT') {
      if (this.dc && this.dc.readyState === 'open') {
        this.dc.send(encodeFrame(FrameType.REQ_ABORT, msg.streamId));
      }
    }
  }

  /**
   * What the page's scripts can see and the browser would send. This document sits at "/", so the cookies of a folder
   * come from the app's own page when the request goes there. The host knows about the hidden ones.
   */
  cookiesFor(url) {
    const cookies = document.cookie;
    try {
      const page = els.appFrame.contentDocument;
      const folder = page.location.pathname.replace(/[^/]*$/, '');
      if (folder === '/' || !url.startsWith(folder)) return cookies;
      const known = new Set(cookies.split('; '));
      return [...page.cookie.split('; ').filter((c) => !known.has(c)), cookies].filter(Boolean).join('; ');
    } catch {
      return cookies; // The app went to another website
    }
  }

  forwardHttpRequest(msg) {
    const body = msg.body ? new Uint8Array(msg.body) : null;
    const hasBody = body && body.byteLength > 0;
    const headObj = {
      method: msg.method,
      url: msg.url,
      origin: msg.origin,
      headers: msg.headers,
      // false: without cookies at all. null: send none, but keep the ones that come back
      cookies: msg.credentials && (msg.fromElsewhere ? null : this.cookiesFor(msg.url)),
    };

    if (!hasBody) {
      return this.sendBinarySyncOrAsync(
        encodeJsonFrame(FrameType.REQ_HEAD, msg.streamId, headObj, Flags.FIN)
      );
    }

    // Single-frame fast-path for small request bodies (JSON POST/PUT/PATCH)
    if (body.byteLength <= this.chunkSize - 2048) {
      return this.sendBinarySyncOrAsync(
        encodeFullFrame(FrameType.REQ_FULL, msg.streamId, headObj, body, Flags.FIN)
      );
    }

    return this.forwardLargeRequest(msg.streamId, headObj, body);
  }

  async forwardLargeRequest(streamId, headObj, body) {
    const pHead = this.sendBinarySyncOrAsync(
      encodeJsonFrame(FrameType.REQ_HEAD, streamId, headObj, Flags.NONE)
    );
    if (pHead) await pHead;

    const bulkCh = this.getBulkChannel();
    for (let off = 0; off < body.byteLength; off += this.chunkSize) {
      const end = Math.min(off + this.chunkSize, body.byteLength);
      const isLast = end >= body.byteLength;
      const slice = body.subarray(off, end);
      const pChunk = this.sendOnChannelSyncOrAsync(
        bulkCh,
        encodeFrame(FrameType.REQ_BODY, streamId, slice, isLast ? Flags.FIN : Flags.NONE)
      );
      if (pChunk) await pChunk;
    }
  }

  handleDataChannelMessage(rawData) {
    const bytes = rawData instanceof Uint8Array ? rawData : new Uint8Array(rawData);
    this.stats.bytesReceived += bytes.byteLength;
    const { type, flags, meta, streamId, payload } = decodeFrame(bytes);

    switch (type) {
      case FrameType.SET_COOKIES:
        for (const cookie of decodeJsonPayload(payload)) {
          // Not every browser takes a secure cookie on http://localhost
          const plain = window.location.protocol === 'http:' && !cookie.startsWith('__');
          document.cookie = plain ? cookie.replace(/; secure$/, '') : cookie;
        }
        break;
      case FrameType.HELLO: {
        const hello = decodeJsonPayload(payload);
        if (hello?.chunkSize) this.chunkSize = hello.chunkSize;
        break;
      }
      case FrameType.RES_FULL: {
        // Zero-copy transfer of combined head+body frame straight to sw.js (1 IPC hop, 0 JSON decode here)
        if (rawData instanceof ArrayBuffer) {
          this.swPort?.postMessage(
            {
              type: 'RES_FULL',
              streamId,
              buf: rawData,
              offset: payload.byteOffset,
              length: payload.byteLength,
            },
            [rawData]
          );
        } else {
          const copy = new Uint8Array(payload.byteLength);
          copy.set(payload);
          this.swPort?.postMessage(
            {
              type: 'RES_FULL',
              streamId,
              buf: copy.buffer,
              offset: 0,
              length: copy.byteLength,
            },
            [copy.buffer]
          );
        }
        break;
      }
      case FrameType.RES_HEAD: {
        const head = decodeJsonPayload(payload);
        this.swPort?.postMessage({
          type: 'RES_HEAD',
          streamId,
          status: head.status,
          statusText: head.statusText,
          headers: head.headers,
          fin: (flags & Flags.FIN) !== 0,
        });
        break;
      }
      case FrameType.RES_BODY: {
        const fin = (flags & Flags.FIN) !== 0;
        if (payload.byteLength > 0 && rawData instanceof ArrayBuffer) {
          // Zero-copy transfer of the incoming DataChannel ArrayBuffer straight to sw.js
          this.swPort?.postMessage(
            {
              type: 'RES_BODY',
              streamId,
              chunk: rawData,
              offset: payload.byteOffset,
              length: payload.byteLength,
              fin,
            },
            [rawData]
          );
        } else if (payload.byteLength > 0) {
          const copy = new Uint8Array(payload.byteLength);
          copy.set(payload);
          this.swPort?.postMessage(
            {
              type: 'RES_BODY',
              streamId,
              chunk: copy.buffer,
              offset: 0,
              length: copy.byteLength,
              fin,
            },
            [copy.buffer]
          );
        } else {
          this.swPort?.postMessage({
            type: 'RES_BODY',
            streamId,
            chunk: null,
            offset: 0,
            length: 0,
            fin,
          });
        }
        break;
      }
      case FrameType.RES_ERROR: {
        const err = decodeJsonPayload(payload);
        this.swPort?.postMessage({
          type: 'RES_ERROR',
          streamId,
          message: err?.message || 'Upstream error',
        });
        break;
      }
      case FrameType.WS_OPENED: {
        const entry = this.wsPorts.get(streamId);
        if (!entry) return;
        const info = decodeJsonPayload(payload);
        entry.port.postMessage({ type: 'open', protocol: info?.protocol || '' });
        break;
      }
      case FrameType.WS_MSG: {
        const entry = this.wsPorts.get(streamId);
        if (!entry) return;
        const isBinary = (flags & Flags.BINARY) !== 0;
        const fin = (flags & Flags.FIN) !== 0;
        const copy = new Uint8Array(payload.byteLength);
        copy.set(payload);
        const list = isBinary ? entry.binaryChunks : entry.textChunks;
        list.push(copy);
        if (fin) {
          let total = 0;
          for (const c of list) total += c.byteLength;
          const merged = new Uint8Array(total);
          let off = 0;
          for (const c of list) {
            merged.set(c, off);
            off += c.byteLength;
          }
          list.length = 0;
          if (isBinary) {
            entry.port.postMessage({ type: 'message', binary: true, data: merged.buffer }, [
              merged.buffer,
            ]);
          } else {
            const text = new TextDecoder().decode(merged);
            entry.port.postMessage({ type: 'message', binary: false, data: text });
          }
        }
        break;
      }
      case FrameType.WS_CLOSE: {
        const entry = this.wsPorts.get(streamId);
        if (!entry) return;
        this.wsPorts.delete(streamId);
        const reason = payload.byteLength ? new TextDecoder().decode(payload) : '';
        entry.port.postMessage({ type: 'close', code: meta || 1000, reason });
        try { entry.port.close(); } catch {}
        break;
      }
      case FrameType.PONG: {
        const sentTs = decodePingPayload(payload);
        const rtt = performance.now() - sentTs;
        this.rttMs = rtt;
        const resolver = this.pendingPings.get(sentTs);
        if (resolver) {
          this.pendingPings.delete(sentTs);
          resolver(rtt);
        }
        break;
      }
      default:
        break;
    }
  }

  ping() {
    return new Promise((resolve, reject) => {
      if (!this.dc || this.dc.readyState !== 'open') {
        reject(new Error('DataChannel not open'));
        return;
      }
      const ts = performance.now();
      const timer = setTimeout(() => {
        this.pendingPings.delete(ts);
        reject(new Error('Ping timeout'));
      }, 5000);
      this.pendingPings.set(ts, (rtt) => {
        clearTimeout(timer);
        resolve(rtt);
      });
      this.dc.send(encodeFrame(FrameType.PING, 0, encodePingPayload(ts)));
    });
  }

  bindDataChannel(dc) {
    this.dc = dc;
    dc.binaryType = 'arraybuffer';
    dc.bufferedAmountLowThreshold = DC_LOW_WATER;

    dc.onmessage = (ev) => {
      this.handleDataChannelMessage(ev.data);
    };

    dc.onclose = () => {
      this.onDisconnect();
    };

    dc.onerror = () => {
      this.onDisconnect();
    };
  }

  bindBulkDataChannel(dc) {
    this.bulkDc = dc;
    dc.binaryType = 'arraybuffer';
    dc.bufferedAmountLowThreshold = DC_LOW_WATER;
    dc.onmessage = (ev) => {
      this.handleDataChannelMessage(ev.data);
    };
    dc.onclose = () => {
      if (this.bulkDc === dc) this.bulkDc = null;
    };
  }

  setupWsIframeBridge() {
    window.addEventListener('message', (ev) => {
      if (ev.origin !== window.location.origin) return;
      const data = ev.data;
      if (!data || data.type !== '__p2p_ws_open' || !ev.ports || !ev.ports[0]) return;

      const port = ev.ports[0];
      const streamId = this.nextWsStreamId++;
      this.wsPorts.set(streamId, { port, binaryChunks: [], textChunks: [] });

      port.onmessage = async (pev) => {
        const m = pev.data;
        if (!m) return;
        if (m.type === 'send') {
          try {
            const bytes = m.binary
              ? new Uint8Array(m.data)
              : new TextEncoder().encode(m.data);
            if (bytes.byteLength === 0) {
              await this.sendBinary(
                encodeFrame(
                  FrameType.WS_MSG,
                  streamId,
                  null,
                  Flags.FIN | (m.binary ? Flags.BINARY : 0)
                )
              );
              return;
            }
            for (let off = 0; off < bytes.byteLength; off += this.chunkSize) {
              const end = Math.min(off + this.chunkSize, bytes.byteLength);
              const isLast = end >= bytes.byteLength;
              const flags = (isLast ? Flags.FIN : 0) | (m.binary ? Flags.BINARY : 0);
              await this.sendBinary(
                encodeFrame(FrameType.WS_MSG, streamId, bytes.subarray(off, end), flags)
              );
            }
          } catch {}
        } else if (m.type === 'close') {
          this.wsPorts.delete(streamId);
          const reason = m.reason ? new TextEncoder().encode(m.reason) : null;
          if (this.dc && this.dc.readyState === 'open') {
            this.dc.send(encodeFrame(FrameType.WS_CLOSE, streamId, reason, Flags.FIN, m.code || 1000));
          }
          try { port.close(); } catch {}
        }
      };

      if (this.dc && this.dc.readyState === 'open') {
        this.dc.send(
          encodeJsonFrame(FrameType.WS_OPEN, streamId, {
            path: data.path || '/',
            protocols: data.protocols || [],
            cookies: data.cookies,
          })
        );
      } else {
        port.postMessage({ type: 'close', code: 1006, reason: 'Tunnel disconnected' });
      }
    });
  }

  async start() {
    const cfg = parseHashConfig();
    if (cfg.mode === 'empty') {
      setStatus(
        'No tunnel parameters in URL',
        'Run `p2p-localhost <port>` on your machine and open the printed share URL.',
        { busy: false }
      );
      return;
    }

    this.state = 'connecting';
    this.setupWsIframeBridge();

    setStatus('Starting proxy worker...');
    const reg = await registerServiceWorker();

    // Auto re-attach if Chrome restarts an idle Service Worker
    navigator.serviceWorker.addEventListener('message', (ev) => {
      if (ev.data?.type !== 'REQUEST_BRIDGE_PORT' || ev.data.have?.includes(this.id)) return;
      if (this.dc?.readyState === 'open') {
        this.attachSwBridge(reg).catch(() => {});
      }
    });

    await this.attachSwBridge(reg);

    const guest = await guestId(cfg.room || cfg.offerCode);
    if (cfg.mode === 'manual') {
      await this.connectManual(cfg.offerCode);
    } else {
      await this.connectAuto(cfg);
    }

    this.dc.send(encodeJsonFrame(FrameType.HELLO, 0, { guest }));
    this.state = 'connected';
    els.manualBox.hidden = true;
    els.screen.hidden = true;
    els.disconnectBar.hidden = true;
    els.appFrame.hidden = false;
    const syncTitle = () => {
      try {
        const title = els.appFrame.contentDocument?.title;
        if (title) document.title = title;
      } catch {}
    };
    els.appFrame.addEventListener('load', syncTitle);

    // The app's first request carries our id in its referrer, so sw.js knows which link it belongs to
    const { href } = window.location;
    window.history.replaceState(null, '', `?p2p=${this.id}${window.location.hash}`);
    els.appFrame.addEventListener('load', () => window.history.replaceState(null, '', href), { once: true });
    els.appFrame.referrerPolicy = 'same-origin';
    els.appFrame.src = '/';
    window.addEventListener('pagehide', () => this.onDisconnect());

    // Keep Service Worker alive & track RTT
    this.heartbeatTimer = setInterval(() => {
      if (this.dc?.readyState === 'open') {
        this.ping().catch(() => {});
        this.swPort?.postMessage({ type: 'PING', ts: Date.now() });
      }
    }, 15000);
  }

  async connectAuto({ room, key, signalUrl, turn }) {
    const peerId = randomToken(8);
    setStatus('Exchanging encrypted handshake...');

    const isLocalSignal =
      typeof signalUrl === 'string' && /^ws:\/\/(localhost|127\.0\.0\.1)\b/i.test(signalUrl);
    const iceServers = isLocalSignal ? [] : [...DEFAULT_ICE_SERVERS];
    if (turn && turn.urls) {
      iceServers.push(turn);
    }
    const pc = new RTCPeerConnection({ iceServers });
    this.pc = pc;

    const dc = pc.createDataChannel('p2p-localhost', { ordered: true });
    this.bindDataChannel(dc);
    const bulkDc = pc.createDataChannel('p2p-bulk', { ordered: true });
    this.bindBulkDataChannel(bulkDc);

    let remoteSet = false;
    let offerSent = false;
    let offerSdp = null;
    const pendingRemoteCandidates = [];
    const localCandidates = [];
    const localCandTypes = new Set();
    const remoteCandTypes = new Set();

    const extractCandType = (candStr) => {
      const m = /\btyp\s+(\w+)/.exec(candStr || '');
      return m ? m[1] : 'unknown';
    };

    const sendOfferAndCandidates = () => {
      if (!offerSdp || dc.readyState === 'open') return;
      signaling.send('host', { type: 'offer', peerId, sdp: offerSdp }).catch(() => {});
      for (const c of localCandidates) {
        signaling.send('host', { type: 'candidate', peerId, candidate: c.candidate, mid: c.mid }).catch(() => {});
      }
    };

    const signaling = await connectSignaling({
      room,
      keyBase64Url: key,
      subscribeChannel: `peer/${peerId}`,
      signalUrl,
      onBrokerReady: () => {
        // When a secondary MQTT broker finishes connecting, resend offer/candidates over it
        if (offerSent && dc.readyState !== 'open') {
          sendOfferAndCandidates();
        }
      },
      onMessage: async (msg) => {
        if (!msg || msg.peerId !== peerId) return;
        if (msg.type === 'answer' && msg.sdp) {
          if (pc.signalingState !== 'have-local-offer') return;
          await pc.setRemoteDescription({ type: 'answer', sdp: msg.sdp });
          remoteSet = true;
          for (const c of pendingRemoteCandidates) {
            try { await pc.addIceCandidate(c); } catch {}
          }
          pendingRemoteCandidates.length = 0;
          // Replay local candidates once answer arrives in case any arrived early
          for (const c of localCandidates) {
            signaling.send('host', { type: 'candidate', peerId, candidate: c.candidate, mid: c.mid }).catch(() => {});
          }
        } else if (msg.type === 'candidate' && msg.candidate) {
          remoteCandTypes.add(extractCandType(msg.candidate));
          const cand = { candidate: msg.candidate, sdpMid: msg.mid || '0' };
          if (remoteSet) {
            try { await pc.addIceCandidate(cand); } catch {}
          } else {
            pendingRemoteCandidates.push(cand);
          }
        }
      },
    });
    this.signaling = signaling;
    this.transport = signaling.transport;

    pc.onicecandidate = (ev) => {
      if (ev.candidate && ev.candidate.candidate) {
        const entry = {
          candidate: ev.candidate.candidate,
          mid: ev.candidate.sdpMid || '0',
        };
        localCandTypes.add(extractCandType(entry.candidate));
        localCandidates.push(entry);
        if (offerSent) {
          signaling.send('host', { type: 'candidate', peerId, ...entry }).catch(() => {});
        }
      }
    };

    setStatus('Opening peer connection...');
    const offer = await pc.createOffer();
    offerSdp = offer.sdp;
    await pc.setLocalDescription(offer);

    const buildDiagError = (prefix) => {
      const localList = localCandTypes.size ? [...localCandTypes].join(',') : 'none';
      const remoteList = remoteCandTypes.size ? [...remoteCandTypes].join(',') : 'none';
      if (remoteSet && !localCandTypes.has('srflx') && !localCandTypes.has('host')) {
        return `${prefix} Browser blocked WebRTC ICE candidates (local=none). In Helium/Chromium privacy browsers, allow WebRTC UDP or disable "Disable non-proxied UDP" for this site.`;
      }
      if (remoteSet && !localCandTypes.has('srflx')) {
        return `${prefix} Answer received, but STUN gathered no public candidate (local=${localList}, ice=${pc.iceConnectionState}). A browser privacy policy, VPN, or UDP firewall is blocking STUN/WebRTC.`;
      }
      if (remoteSet) {
        return `${prefix} Answer received (ice=${pc.iceConnectionState}, local=${localList}, remote=${remoteList}) — likely symmetric NAT or UDP firewall.`;
      }
      return `${prefix} No response from host (local=${localList}). Check that p2p-localhost is running.`;
    };

    const openPromise = new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        reject(new Error(buildDiagError('Peer connection timed out.')));
      }, 15000);
      dc.onopen = () => {
        clearTimeout(timer);
        resolve();
      };
      pc.onconnectionstatechange = () => {
        if (pc.connectionState === 'failed') {
          clearTimeout(timer);
          reject(new Error(buildDiagError('WebRTC ICE connection failed.')));
        }
      };
    });

    offerSent = true;
    await signaling.send('host', { type: 'offer', peerId, sdp: offerSdp });
    for (const c of localCandidates) {
      signaling.send('host', { type: 'candidate', peerId, candidate: c.candidate, mid: c.mid }).catch(() => {});
    }

    // Retry offer + candidates periodically while waiting for answer/ICE
    const resendTimer = setInterval(() => {
      if (dc.readyState !== 'open' && !remoteSet) {
        sendOfferAndCandidates();
      }
    }, 2500);

    try {
      await openPromise;
    } finally {
      clearInterval(resendTimer);
      // Signaling is no longer needed once WebRTC DataChannel is open!
      signaling.close();
      this.signaling = null;
    }
  }

  async connectManual(offerCode) {
    setStatus('Preparing zero-relay answer...');
    this.transport = 'manual';

    const parsed = await decompressJson(offerCode);
    if (!parsed || parsed.t !== 'o' || !parsed.s) {
      throw new Error('Invalid manual offer code');
    }

    const pc = new RTCPeerConnection({ iceServers: [] });
    this.pc = pc;

    const dcPromise = new Promise((resolve, reject) => {
      pc.ondatachannel = (ev) => {
        const dc = ev.channel;
        this.bindDataChannel(dc);
        if (dc.readyState === 'open') {
          resolve(dc);
        } else {
          dc.onopen = () => resolve(dc);
          dc.onerror = () => reject(new Error('DataChannel failed'));
        }
      };
      pc.onconnectionstatechange = () => {
        if (pc.connectionState === 'failed') {
          reject(new Error('WebRTC connection failed'));
        }
      };
    });

    await pc.setRemoteDescription({ type: 'offer', sdp: parsed.s });
    const answer = await pc.createAnswer();
    await pc.setLocalDescription(answer);

    // Wait for local ICE candidates to bundle into localDescription
    await new Promise((resolve) => {
      if (pc.iceGatheringState === 'complete') return resolve();
      const timer = setTimeout(resolve, 1000);
      pc.onicegatheringstatechange = () => {
        if (pc.iceGatheringState === 'complete') {
          clearTimeout(timer);
          resolve();
        }
      };
    });

    const answerCode = await compressJson({ t: 'a', s: pc.localDescription.sdp });
    setStatus('Manual handshake ready', 'Paste this answer back into your p2p-localhost terminal.', { busy: false });
    els.answerOutput.value = answerCode;
    els.manualBox.hidden = false;

    els.copyBtn.onclick = async () => {
      try {
        await navigator.clipboard.writeText(answerCode);
        els.copyBtn.textContent = 'Copied';
        setTimeout(() => { els.copyBtn.textContent = 'Copy answer'; }, 1500);
      } catch {
        els.answerOutput.select();
        document.execCommand('copy');
      }
    };

    await dcPromise;
  }

  onDisconnect() {
    if (this.state === 'disconnected') return;
    this.state = 'disconnected';
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    try {
      this.swWorker?.postMessage({ type: 'DETACH_BRIDGE', link: this.id });
    } catch {}
    if (!els.appFrame.hidden) {
      els.disconnectBar.hidden = false;
    }
  }
}

const client = new TunnelClient();
window.__p2p = client;

if (els.reconnectBtn) {
  els.reconnectBtn.onclick = () => window.location.reload();
}

client.start().catch((err) => {
  client.state = 'error';
  setStatus('Connection failed', err.message || String(err), { busy: false });
});
