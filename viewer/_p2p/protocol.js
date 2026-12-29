/**
 * Binary multiplexed framing protocol over WebRTC DataChannel (SCTP).
 *
 * Frame layout (8-byte big-endian header, 4-byte aligned):
 *   Byte 0:    uint8  type
 *   Byte 1:    uint8  flags (bit 0 = FIN, bit 1 = BINARY)
 *   Byte 2..3: uint16 meta  (WS close code or reserved)
 *   Byte 4..7: uint32 streamId
 *   Byte 8..N: payload bytes (SCTP delivers exact message boundaries)
 *
 * Full single-frame layout (REQ_FULL / RES_FULL):
 *   Byte 8..11:  uint32 headJsonLen
 *   Byte 12..M:  UTF-8 JSON header bytes
 *   Byte M..N:   raw body bytes
 *
 * Zero Node-only dependencies — runs identically in browsers, Service Workers, and Node 22+.
 */

export const HEADER_SIZE = 8;

export const FrameType = Object.freeze({
  REQ_HEAD: 0x01,
  REQ_BODY: 0x02,
  REQ_ABORT: 0x03,
  REQ_FULL: 0x04,

  RES_HEAD: 0x11,
  RES_BODY: 0x12,
  RES_ERROR: 0x13,
  RES_FULL: 0x14,

  WS_OPEN: 0x20,
  WS_OPENED: 0x21,
  WS_MSG: 0x22,
  WS_CLOSE: 0x23,

  PING: 0x30,
  PONG: 0x31,
  HELLO: 0x32,
  SET_COOKIES: 0x33,
});

export const Flags = Object.freeze({
  NONE: 0x00,
  FIN: 0x01,
  BINARY: 0x02,
});

export const DEFAULT_CHUNK_SIZE = 16384; // 16 KiB safe floor across all browsers
export const MAX_CHUNK_SIZE = 131072; // 128 KiB halves SCTP/IPC framing overhead on large streams

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();
const hasNodeBuffer = typeof Buffer !== 'undefined' && typeof Buffer.allocUnsafe === 'function';

function allocFrameBuffer(size) {
  return hasNodeBuffer ? Buffer.allocUnsafe(size) : new Uint8Array(size);
}

/**
 * Encode a binary frame.
 * @param {number} type
 * @param {number} streamId
 * @param {Uint8Array|null} [payload]
 * @param {number} [flags]
 * @param {number} [meta]
 * @returns {Uint8Array}
 */
export function encodeFrame(type, streamId, payload = null, flags = 0, meta = 0) {
  const payloadLen = payload ? payload.byteLength : 0;
  const out = allocFrameBuffer(HEADER_SIZE + payloadLen);
  out[0] = type;
  out[1] = flags;
  out[2] = (meta >>> 8) & 0xff;
  out[3] = meta & 0xff;
  out[4] = (streamId >>> 24) & 0xff;
  out[5] = (streamId >>> 16) & 0xff;
  out[6] = (streamId >>> 8) & 0xff;
  out[7] = streamId & 0xff;
  if (payloadLen > 0) {
    out.set(payload, HEADER_SIZE);
  }
  return out;
}

/**
 * Encode a JSON-payload frame with single-pass UTF-8 encodeInto (avoids intermediate allocation).
 */
export function encodeJsonFrame(type, streamId, obj, flags = 0, meta = 0) {
  const json = JSON.stringify(obj);
  const maxBytes = json.length * 3;
  const out = allocFrameBuffer(HEADER_SIZE + maxBytes);
  out[0] = type;
  out[1] = flags;
  out[2] = (meta >>> 8) & 0xff;
  out[3] = meta & 0xff;
  out[4] = (streamId >>> 24) & 0xff;
  out[5] = (streamId >>> 16) & 0xff;
  out[6] = (streamId >>> 8) & 0xff;
  out[7] = streamId & 0xff;
  const { written } = textEncoder.encodeInto(json, out.subarray(HEADER_SIZE));
  return out.subarray(0, HEADER_SIZE + written);
}

/**
 * Encode a combined head-JSON + raw-body frame (REQ_FULL / RES_FULL) in a single allocation.
 * Avoids multi-frame SCTP & MessagePort round-trips for small HTTP messages.
 */
export function encodeFullFrame(type, streamId, headObj, bodyBytes = null, flags = Flags.FIN) {
  const json = JSON.stringify(headObj);
  const bodyLen = bodyBytes ? bodyBytes.byteLength : 0;
  const maxHeadBytes = json.length * 3;
  const out = allocFrameBuffer(HEADER_SIZE + 4 + maxHeadBytes + bodyLen);
  const { written: hl } = textEncoder.encodeInto(json, out.subarray(12));
  out[0] = type;
  out[1] = flags;
  out[2] = 0;
  out[3] = 0;
  out[4] = (streamId >>> 24) & 0xff;
  out[5] = (streamId >>> 16) & 0xff;
  out[6] = (streamId >>> 8) & 0xff;
  out[7] = streamId & 0xff;
  out[8] = (hl >>> 24) & 0xff;
  out[9] = (hl >>> 16) & 0xff;
  out[10] = (hl >>> 8) & 0xff;
  out[11] = hl & 0xff;
  if (bodyLen > 0) {
    out.set(bodyBytes, 12 + hl);
  }
  return out.subarray(0, 12 + hl + bodyLen);
}

/**
 * Decode a REQ_FULL / RES_FULL payload into { head, body }.
 * @param {Uint8Array} payload
 */
export function decodeFullPayload(payload) {
  if (!payload || payload.byteLength < 4) {
    throw new Error('Truncated full-frame payload');
  }
  const headLen =
    ((payload[0] << 24) | (payload[1] << 16) | (payload[2] << 8) | payload[3]) >>> 0;
  if (4 + headLen > payload.byteLength) {
    throw new Error(`Invalid full-frame headLen=${headLen}`);
  }
  const head = JSON.parse(textDecoder.decode(payload.subarray(4, 4 + headLen)));
  const body = payload.subarray(4 + headLen);
  return { head, body };
}

/**
 * Decode a binary frame from a Uint8Array, Buffer, or ArrayBuffer.
 * Always respects byteOffset / byteLength (safe for pooled Node Buffers).
 * @param {Uint8Array|ArrayBuffer} raw
 */
export function decodeFrame(raw) {
  const bytes = raw instanceof Uint8Array ? raw : new Uint8Array(raw);
  if (bytes.byteLength < HEADER_SIZE) {
    throw new Error(`Truncated frame: ${bytes.byteLength} bytes`);
  }
  const type = bytes[0];
  const flags = bytes[1];
  const meta = (bytes[2] << 8) | bytes[3];
  const streamId =
    ((bytes[4] << 24) | (bytes[5] << 16) | (bytes[6] << 8) | bytes[7]) >>> 0;
  const payload = bytes.subarray(HEADER_SIZE);
  return { type, flags, meta, streamId, payload };
}

/**
 * Decode UTF-8 JSON payload from a frame.
 * @param {Uint8Array} payload
 */
export function decodeJsonPayload(payload) {
  if (!payload || payload.byteLength === 0) return null;
  return JSON.parse(textDecoder.decode(payload));
}

/**
 * Encode an 8-byte float64 timestamp for PING/PONG.
 */
export function encodePingPayload(tsMs) {
  const buf = new Uint8Array(8);
  new DataView(buf.buffer).setFloat64(0, tsMs, false);
  return buf;
}

/**
 * Decode an 8-byte float64 timestamp from PING/PONG.
 */
export function decodePingPayload(payload) {
  if (payload.byteLength < 8) return 0;
  return new DataView(payload.buffer, payload.byteOffset, payload.byteLength).getFloat64(0, false);
}

/**
 * Compute optimal payload chunk size given negotiated DataChannel maxMessageSize.
 */
export function computeChunkSize(maxMessageSize, cap = MAX_CHUNK_SIZE) {
  if (!Number.isFinite(maxMessageSize) || maxMessageSize <= HEADER_SIZE + 1024) {
    return DEFAULT_CHUNK_SIZE;
  }
  const usable = Math.floor((maxMessageSize - HEADER_SIZE) / 1024) * 1024;
  return Math.max(DEFAULT_CHUNK_SIZE, Math.min(usable, cap));
}

/**
 * HTTP/1.1 hop-by-hop headers that must not be forwarded across the proxy boundary.
 */
export const HOP_BY_HOP_HEADERS = new Set([
  'connection',
  'keep-alive',
  'proxy-authenticate',
  'proxy-authorization',
  'te',
  'trailer',
  'transfer-encoding',
  'upgrade',
]);

/**
 * HTTP status codes that cannot carry a response body per Fetch spec.
 */
export const NULL_BODY_STATUSES = new Set([101, 204, 205, 304]);
