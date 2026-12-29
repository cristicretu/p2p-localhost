/**
 * Zero-dependency Web Crypto AES-256-GCM + deflate-raw compression helpers.
 * Works identically in Node 22+ and modern browsers.
 *
 * Used to end-to-end encrypt all SDP offers/answers and ICE candidates before
 * touching any public signaling relay, and to compress manual copy-paste SDPs.
 */

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

export function toBase64Url(bytes) {
  let binary = '';
  const chunkSize = 0x8000;
  for (let i = 0; i < bytes.length; i += chunkSize) {
    binary += String.fromCharCode(...bytes.subarray(i, i + chunkSize));
  }
  return btoa(binary).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

export function fromBase64Url(str) {
  const padded = str.replace(/-/g, '+').replace(/_/g, '/') + '='.repeat((4 - (str.length % 4)) % 4);
  const binary = atob(padded);
  const out = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i++) {
    out[i] = binary.charCodeAt(i);
  }
  return out;
}

export function randomToken(byteLen = 16) {
  const bytes = new Uint8Array(byteLen);
  crypto.getRandomValues(bytes);
  return toBase64Url(bytes);
}

export async function importAesKey(keyBase64Url) {
  const raw = fromBase64Url(keyBase64Url);
  return crypto.subtle.importKey('raw', raw, { name: 'AES-GCM' }, false, ['encrypt', 'decrypt']);
}

/**
 * Derive an opaque public signaling topic ID from the secret key + room salt
 * so signaling brokers never see the encryption key.
 */
export async function deriveTopicId(room, keyBase64Url) {
  const data = textEncoder.encode(`p2p-localhost:v1:${room}:${keyBase64Url}`);
  const digest = await crypto.subtle.digest('SHA-256', data);
  return toBase64Url(new Uint8Array(digest).subarray(0, 16));
}

/**
 * Encrypt a JSON-serializable object into a base64url string (12-byte IV + ciphertext).
 */
export async function encryptJson(aesKey, obj) {
  const iv = new Uint8Array(12);
  crypto.getRandomValues(iv);
  const plaintext = textEncoder.encode(JSON.stringify(obj));
  const ciphertext = new Uint8Array(
    await crypto.subtle.encrypt({ name: 'AES-GCM', iv }, aesKey, plaintext)
  );
  const combined = new Uint8Array(iv.byteLength + ciphertext.byteLength);
  combined.set(iv, 0);
  combined.set(ciphertext, iv.byteLength);
  return toBase64Url(combined);
}

/**
 * Decrypt a base64url string produced by encryptJson.
 */
export async function decryptJson(aesKey, encoded) {
  const combined = fromBase64Url(encoded);
  if (combined.byteLength < 28) {
    throw new Error('Ciphertext too short');
  }
  const iv = combined.subarray(0, 12);
  const ciphertext = combined.subarray(12);
  const plaintext = await crypto.subtle.decrypt({ name: 'AES-GCM', iv }, aesKey, ciphertext);
  return JSON.parse(textDecoder.decode(plaintext));
}

async function readAllStream(readable) {
  const reader = readable.getReader();
  const chunks = [];
  let total = 0;
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    chunks.push(value);
    total += value.byteLength;
  }
  const out = new Uint8Array(total);
  let offset = 0;
  for (const c of chunks) {
    out.set(c, offset);
    offset += c.byteLength;
  }
  return out;
}

/**
 * Compress a JSON object with deflate-raw + base64url (for manual zero-relay SDP exchange).
 */
export async function compressJson(obj) {
  const bytes = textEncoder.encode(JSON.stringify(obj));
  const cs = new CompressionStream('deflate-raw');
  const writer = cs.writable.getWriter();
  writer.write(bytes);
  writer.close();
  const compressed = await readAllStream(cs.readable);
  return toBase64Url(compressed);
}

/**
 * Decompress a base64url deflate-raw string produced by compressJson.
 */
export async function decompressJson(encoded) {
  const bytes = fromBase64Url(encoded.trim());
  const ds = new DecompressionStream('deflate-raw');
  const writer = ds.writable.getWriter();
  writer.write(bytes);
  writer.close();
  const decompressed = await readAllStream(ds.readable);
  return JSON.parse(textDecoder.decode(decompressed));
}
