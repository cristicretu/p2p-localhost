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
 * Zero Node-only dependencies — runs identically in browsers, Service Workers, and Node 22+.
 */

export const HEADER_SIZE = 8;

export const FrameType = Object.freeze({
  REQ_HEAD: 0x01,
  REQ_BODY: 0x02,
  REQ_ABORT: 0x03,

  RES_HEAD: 0x11,
  RES_BODY: 0x12,
  RES_ERROR: 0x13,

  WS_OPEN: 0x20,
  WS_OPENED: 0x21,
  WS_MSG: 0x22,
  WS_CLOSE: 0x23,

  PING: 0x30,
  PONG: 0x31,
  HELLO: 0x32,
});

export const Flags = Object.freeze({
  NONE: 0x00,
  FIN: 0x01,
  BINARY: 0x02,
});

export const DEFAULT_CHUNK_SIZE = 16384; // 16 KiB safe floor across all browsers
export const MAX_CHUNK_SIZE = 65536; // 64 KiB when negotiated maxMessageSize allows

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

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
  const out = new Uint8Array(HEADER_SIZE + payloadLen);
  const view = new DataView(out.buffer, out.byteOffset, out.byteLength);
  view.setUint8(0, type);
  view.setUint8(1, flags);
  view.setUint16(2, meta & 0xffff, false);
  view.setUint32(4, streamId >>> 0, false);
  if (payloadLen > 0) {
    out.set(payload, HEADER_SIZE);
  }
  return out;
}

/**
 * Encode a JSON-payload frame.
 */
export function encodeJsonFrame(type, streamId, obj, flags = 0, meta = 0) {
  const payload = textEncoder.encode(JSON.stringify(obj));
  return encodeFrame(type, streamId, payload, flags, meta);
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
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const type = view.getUint8(0);
  const flags = view.getUint8(1);
  const meta = view.getUint16(2, false);
  const streamId = view.getUint32(4, false);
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
