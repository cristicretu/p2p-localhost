import test from 'node:test';
import assert from 'node:assert/strict';
import {
  FrameType,
  Flags,
  encodeFrame,
  encodeJsonFrame,
  encodeFullFrame,
  decodeFrame,
  decodeJsonPayload,
  decodeFullPayload,
  encodePingPayload,
  decodePingPayload,
  computeChunkSize,
} from '../viewer/_p2p/protocol.js';
import {
  randomToken,
  importAesKey,
  deriveTopicId,
  encryptJson,
  decryptJson,
  compressJson,
  decompressJson,
} from '../viewer/_p2p/crypto.js';
import {
  buildConnectPacket,
  buildSubscribePacket,
  buildPublishPacket,
  parseMqttPackets,
} from '../viewer/_p2p/mqtt-ws.js';
import { rewriteLocationHeader, sanitizeCspForIframe } from '../src/host.mjs';
import { CookieJar, CookieJars } from '../src/cookies.mjs';

test('binary frame encode/decode preserves header, payload, and pooled Buffer byteOffset', () => {
  const payload = new Uint8Array([1, 2, 3, 4, 250, 255]);
  const frame = encodeFrame(FrameType.RES_BODY, 0xdeadbeef, payload, Flags.FIN | Flags.BINARY, 1000);

  // Place frame inside a larger slab with non-zero byteOffset to catch DataView offset bugs
  const slab = Buffer.alloc(frame.byteLength + 37, 0xaa);
  Buffer.from(frame).copy(slab, 19);
  const sliced = slab.subarray(19, 19 + frame.byteLength);

  const decoded = decodeFrame(sliced);
  assert.equal(decoded.type, FrameType.RES_BODY);
  assert.equal(decoded.flags, Flags.FIN | Flags.BINARY);
  assert.equal(decoded.meta, 1000);
  assert.equal(decoded.streamId, 0xdeadbeef);
  assert.deepEqual(Array.from(decoded.payload), Array.from(payload));
});

test('JSON and ping frame round-trips', () => {
  const obj = { method: 'POST', url: '/api/echo?a=1', headers: [['x-test', 'ok']] };
  const frame = encodeJsonFrame(FrameType.REQ_HEAD, 7, obj, Flags.FIN);
  const decoded = decodeFrame(frame);
  assert.equal(decoded.streamId, 7);
  assert.deepEqual(decodeJsonPayload(decoded.payload), obj);

  const ts = 123456.789;
  const ping = encodeFrame(FrameType.PING, 0, encodePingPayload(ts));
  const decPing = decodeFrame(ping);
  assert.equal(decodePingPayload(decPing.payload), ts);
});

test('REQ_FULL / RES_FULL combined frame round-trips cleanly with binary body and byteOffset', () => {
  const head = { status: 200, statusText: 'OK', headers: [['content-type', 'application/octet-stream']] };
  const body = new Uint8Array([0, 1, 2, 127, 128, 255]);
  const frame = encodeFullFrame(FrameType.RES_FULL, 42, head, body, Flags.FIN);

  const slab = Buffer.alloc(frame.byteLength + 29, 0xee);
  Buffer.from(frame).copy(slab, 11);
  const sliced = slab.subarray(11, 11 + frame.byteLength);

  const dec = decodeFrame(sliced);
  assert.equal(dec.type, FrameType.RES_FULL);
  assert.equal(dec.streamId, 42);
  assert.equal(dec.flags, Flags.FIN);
  const full = decodeFullPayload(dec.payload);
  assert.deepEqual(full.head, head);
  assert.deepEqual(Array.from(full.body), Array.from(body));

  // Empty body round-trip
  const emptyFrame = encodeFullFrame(FrameType.RES_FULL, 43, head, null, Flags.FIN);
  const emptyDec = decodeFullPayload(decodeFrame(emptyFrame).payload);
  assert.deepEqual(emptyDec.head, head);
  assert.equal(emptyDec.body.byteLength, 0);
});

test('computeChunkSize respects bounds', () => {
  assert.equal(computeChunkSize(16384), 16384);
  assert.equal(computeChunkSize(262144, 65536), 65536);
  assert.equal(computeChunkSize(262144, 131072), 131072);
  assert.equal(computeChunkSize(0), 16384);
});

test('AES-256-GCM encryption round-trip and tamper rejection', async () => {
  const keyStr = randomToken(32);
  const aesKey = await importAesKey(keyStr);
  const msg = { type: 'offer', peerId: 'abc', sdp: 'v=0\r\no=- 1 2 IN IP4 127.0.0.1\r\n' };
  const enc = await encryptJson(aesKey, msg);
  assert.ok(!enc.includes('127.0.0.1'));
  const dec = await decryptJson(aesKey, enc);
  assert.deepEqual(dec, msg);

  // Wrong key must reject
  const wrongKey = await importAesKey(randomToken(32));
  await assert.rejects(() => decryptJson(wrongKey, enc));

  // Topic ID derivation is deterministic and distinct from key
  const t1 = await deriveTopicId('room1', keyStr);
  const t2 = await deriveTopicId('room1', keyStr);
  assert.equal(t1, t2);
  assert.notEqual(t1, keyStr);
});

test('deflate-raw JSON compression shrinks SDP cleanly', async () => {
  const sdp = 'v=0\r\no=- 12345 2 IN IP4 127.0.0.1\r\n'.repeat(15);
  const compressed = await compressJson({ t: 'o', s: sdp });
  assert.ok(compressed.length < sdp.length / 2);
  const restored = await decompressJson(compressed);
  assert.equal(restored.s, sdp);
});

test('MQTT v3.1.1 packet codec handles fragmented and coalesced packets', () => {
  const conn = buildConnectPacket('test-client');
  assert.equal(conn[0], 0x10);
  const sub = buildSubscribePacket(1, 'p2plh/v1/abc/host');
  assert.equal(sub[0], 0x82);

  const pub1 = buildPublishPacket('p2plh/v1/abc/host', '{"a":1}');
  const pub2 = buildPublishPacket('p2plh/v1/abc/peer/1', '{"b":"hello world"}');
  const merged = new Uint8Array(pub1.length + pub2.length);
  merged.set(pub1, 0);
  merged.set(pub2, pub1.length);

  // Split mid-packet to test reassembly
  const partA = merged.subarray(0, pub1.length + 5);
  const partB = merged.subarray(pub1.length + 5);

  const r1 = parseMqttPackets(partA);
  assert.equal(r1.packets.length, 1);
  assert.equal(r1.packets[0].topic, 'p2plh/v1/abc/host');
  assert.equal(r1.packets[0].message, '{"a":1}');
  assert.equal(r1.remaining.length, 5);

  const combined = new Uint8Array(r1.remaining.length + partB.length);
  combined.set(r1.remaining, 0);
  combined.set(partB, r1.remaining.length);
  const r2 = parseMqttPackets(combined);
  assert.equal(r2.packets.length, 1);
  assert.equal(r2.packets[0].message, '{"b":"hello world"}');
  assert.equal(r2.remaining.length, 0);
});

test('header sanitization rewrites localhost Location and strips frame-ancestors CSP', () => {
  assert.equal(
    rewriteLocationHeader('http://127.0.0.1:3000/login?next=%2F', '127.0.0.1', 3000),
    '/login?next=%2F'
  );
  assert.equal(
    rewriteLocationHeader('http://localhost:3000/dashboard#top', '127.0.0.1', 3000),
    '/dashboard#top'
  );
  assert.equal(
    rewriteLocationHeader('https://example.com/oauth', '127.0.0.1', 3000),
    'https://example.com/oauth'
  );
  assert.equal(
    sanitizeCspForIframe("default-src 'self'; frame-ancestors 'none'; img-src *"),
    "default-src 'self'; img-src *"
  );
});

test('the cookie jar keeps, scopes, expires and removes cookies like a browser', () => {
  const jar = new CookieJar();
  const now = Date.parse('2026-01-01T00:00:00Z');
  const store = (line, path = '/') => jar.store(line, path, now);
  const header = (path = '/', visible, at = now) => jar.header(path, visible, at);

  // The page never hears of an HttpOnly cookie, and gets the others in a form document.cookie takes
  assert.equal(store('sid=a=b==; Path=/; HttpOnly; Secure; SameSite=Lax'), null);
  assert.equal(store('theme=dark; path=/; Max-Age=60; SameSite=Lax'), 'theme=dark; path=/; expires=Thu, 01 Jan 2026 00:01:00 GMT');
  assert.equal(header(), 'sid=a=b==; theme=dark');
  assert.equal(header('/', undefined, now + 61e3), 'sid=a=b==');

  // The browser has the last word on what scripts can see, but can't pass off a hidden one
  assert.equal(header('/', 'theme=light; other=1; sid=forged'), 'sid=a=b==; theme=light; other=1');
  assert.equal(header('/', ''), 'sid=a=b==');

  // Folders, with and without a Path. "/admin" is not "/administrator"
  store('adm=1; Path=/admin; HttpOnly');
  store('here=1', '/shop/cart/add?x=/y/z');
  assert.equal(header('/admin?x', ''), 'adm=1; sid=a=b==');
  assert.equal(header('/administrator', ''), 'sid=a=b==');
  assert.equal(header('/shop/cart', 'theme=light'), 'here=1; sid=a=b==; theme=light');
  assert.equal(header('/shop', ''), 'sid=a=b==');

  // The ways servers remove one: PHP and Rails style dates, and Max-Age, which wins over Expires
  for (const end of ['expires=Thu, 01-Jan-1970 00:00:01 GMT', 'Max-Age=0', 'Max-Age=-1; Expires=Fri, 01 Jan 2038 00:00:00 GMT']) {
    store('sid=x; Path=/; HttpOnly');
    assert.match(header(), /sid=x/);
    assert.equal(store(`sid=; Path=/; ${end}`), 'sid=; path=/; expires=Thu, 01 Jan 1970 00:00:00 GMT');
    assert.doesNotMatch(header(), /sid/);
  }

  // One that turns HttpOnly is taken away from the page
  store('t=1; Path=/');
  assert.equal(store('t=2; Path=/; HttpOnly'), 't=; path=/; expires=Thu, 01 Jan 1970 00:00:00 GMT');
  assert.match(header('/', ''), /t=2/);

  // Not cookies, or not ours
  for (const line of ['', 'nothing', '=x', 'a=1; Domain=example.com']) assert.equal(store(line), null);
  assert.doesNotMatch(header(), /a=1/);
  assert.equal(store('a=1; Domain=localhost; Path=/'), 'a=1; path=/');

  const jars = new CookieJars(2);
  jars.of('one').store('x=1; Path=/', '/');
  jars.of('two');
  assert.equal(jars.of('one').header('/'), 'x=1');
  jars.of('three');
  assert.equal(jars.of('one').header('/'), 'x=1');
  assert.equal(jars.of('two').header('/'), '');
});
