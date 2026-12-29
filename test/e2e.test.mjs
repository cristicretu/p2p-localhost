/**
 * End-to-End Real Chromium Verification for p2p-localhost.
 *
 * Proves:
 *  1. Browser opens viewer on a SEPARATE origin from the demo server and sends ZERO
 *     direct requests to the demo server port (100% of HTTP & WS traffic crosses WebRTC + SW).
 *  2. Full HTML/CSS/JS/PNG page renders identically inside the full-bleed viewer.
 *  3. 30 parallel assets load concurrently with 0 failures.
 *  4. POST JSON round-trip & 512 KiB binary upload match SHA-256 bit-for-bit.
 *  5. Streaming SSE delivers chunks incrementally (not buffered until end).
 *  6. 10 MiB binary download matches SHA-256 bit-for-bit over chunked SCTP backpressure.
 *  7. 302 localhost redirect rewriting, 204 No Content, HEAD, and 404 custom headers work.
 *  8. Live WebSocket echo (text + binary) works through the injected ws-shim over WebRTC.
 *  9. Signaling carries ONLY encrypted SDP (~KB), 0 bytes of HTTP payloads.
 * 10. Manual zero-relay copy/paste SDP mode works completely offline (0 signaling, 0 STUN).
 * 11. Several links open in one browser each keep to their own server, also after the worker restarts.
 * 12. The CLI shares a server that listens on localhost (::1 on a Mac), finds a free viewer port, and stops with a guest connected.
 * 13. Signing in works as it does without a tunnel, each guest for themselves, and lasts through a reload.
 * 14. Live public internet MQTT-over-WSS zero-server signaling works end-to-end.
 */

import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import fs from 'node:fs';
import http from 'node:http';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { spawn } from 'node:child_process';
import * as playwright from 'playwright-core';
import { startDemoServer } from '../demo/server.mjs';
import { startStaticViewerServer } from '../src/static-viewer.mjs';
import { startHost, startManualHost, cleanupWebRtc } from '../src/host.mjs';

const { chromium } = playwright;
const ENGINE = process.env.BROWSER || 'chromium'; // or webkit, firefox

export function findChromiumExecutable() {
  try {
    const pwDefault = chromium.executablePath();
    if (pwDefault && fs.existsSync(pwDefault)) return pwDefault;
  } catch {}

  const candidates = [
    '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
    '/Applications/Chromium.app/Contents/MacOS/Chromium',
    '/usr/bin/chromium',
    '/usr/bin/chromium-browser',
    '/usr/bin/google-chrome',
  ];

  // Scan Playwright cache across macOS and Linux
  const cacheDirs = [
    path.join(os.homedir(), 'Library', 'Caches', 'ms-playwright'),
    path.join(os.homedir(), '.cache', 'ms-playwright'),
  ];
  for (const pwCache of cacheDirs) {
    if (!fs.existsSync(pwCache)) continue;
    for (const entry of fs.readdirSync(pwCache).sort().reverse()) {
      if (!entry.startsWith('chromium')) continue;
      const sub = path.join(pwCache, entry);
      for (const rel of [
        'chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing',
        'chrome-mac/Chromium.app/Contents/MacOS/Chromium',
        'chrome-headless-shell-mac-arm64/chrome-headless-shell',
        'chrome-linux/chrome',
        'chrome-headless-shell-linux64/chrome-headless-shell',
      ]) {
        const full = path.join(sub, rel);
        if (fs.existsSync(full)) candidates.push(full);
      }
    }
  }
  for (const c of candidates) {
    if (fs.existsSync(c)) return c;
  }
  throw new Error('No Chromium or Google Chrome executable found');
}

async function runCoreSuite(browser, { modeLabel, usePublicMqtt = false }) {
  const demo = await startDemoServer();
  const viewer = await startStaticViewerServer({
    host: 'localhost',
    port: 0,
    enableLocalSignal: !usePublicMqtt,
  });

  const host = await startHost({
    targetHost: '127.0.0.1',
    targetPort: demo.port,
    signalUrl: usePublicMqtt ? null : viewer.signalUrl,
    iceServers: usePublicMqtt
      ? ['stun:stun.l.google.com:19302', 'stun:stun1.l.google.com:19302']
      : [],
  });

  const context = await browser.newContext();
  const page = await context.newPage();

  const directDemoHits = [];
  const consoleErrors = [];
  page.on('request', (req) => {
    const u = req.url();
    if (u.includes(`:${demo.port}/`) || u.endsWith(`:${demo.port}`)) {
      directDemoHits.push(u);
    }
  });
  page.on('pageerror', (err) => consoleErrors.push(err.message));

  try {
    const shareUrl = host.buildShareUrl(`${viewer.origin}/`);
    assert.notEqual(viewer.origin, demo.origin);

    const tConnect = performance.now();
    await page.goto(shareUrl, { waitUntil: 'domcontentloaded' });

    // Wait for full-bleed proxied iframe to mount and run demo app script
    await page.waitForFunction(
      () => {
        const frame = document.getElementById('app-frame');
        return (
          window.__p2p?.state === 'connected' &&
          frame &&
          !frame.hidden &&
          frame.contentWindow?.__demoAppLoaded === true
        );
      },
      null,
      { timeout: 15000 }
    );
    const connectMs = performance.now() - tConnect;

    // 1. Verify DOM, CSS, PNG, title sync, and 30 concurrent SVG tiles rendered inside iframe
    const renderCheck = await page.evaluate(async () => {
      const frame = document.getElementById('app-frame');
      const doc = frame.contentDocument;
      const win = frame.contentWindow;
      const h1 = doc.querySelector('h1')?.textContent;
      const h1FontSize = win.getComputedStyle(doc.querySelector('h1')).fontSize;
      const logo = doc.getElementById('demo-logo');
      // Wait for logo + 30 tiles to finish decoding
      const imgs = Array.from(doc.querySelectorAll('img'));
      await Promise.all(
        imgs.map((img) =>
          img.complete
            ? Promise.resolve()
            : new Promise((r) => {
                img.onload = r;
                img.onerror = r;
              })
        )
      );
      const loadedImgs = imgs.filter((i) => i.complete && i.naturalWidth > 0).length;
      if (doc.readyState !== 'complete') {
        await new Promise((r) => frame.addEventListener('load', r, { once: true }));
      }
      for (let i = 0; i < 40 && document.title !== doc.title; i++) await new Promise((r) => setTimeout(r, 25));
      return {
        parentTitle: document.title,
        h1,
        h1FontSize,
        logoWidth: logo.naturalWidth,
        logoHeight: logo.naturalHeight,
        totalImgs: imgs.length,
        loadedImgs,
        frameOrigin: win.location.origin,
      };
    });

    assert.equal(renderCheck.h1, 'Local Demo App');
    assert.equal(renderCheck.parentTitle, 'Local Demo App');
    assert.equal(renderCheck.h1FontSize, '22px');
    assert.equal(renderCheck.logoWidth, 32);
    assert.equal(renderCheck.logoHeight, 32);
    assert.equal(renderCheck.totalImgs, 31); // logo + 30 tiles
    assert.equal(renderCheck.loadedImgs, 31);
    assert.equal(renderCheck.frameOrigin, viewer.origin);

    // 2. Concurrent 30-asset fetch benchmark inside iframe
    const concurrentCheck = await page.evaluate(async () => {
      const win = document.getElementById('app-frame').contentWindow;
      const t0 = performance.now();
      const results = await Promise.all(
        Array.from({ length: 30 }, (_, i) =>
          win.fetch(`/assets/tile-${i}.svg`).then(async (r) => ({
            status: r.status,
            idx: r.headers.get('x-tile-index'),
            text: await r.text(),
          }))
        )
      );
      return {
        elapsedMs: performance.now() - t0,
        allOk: results.every((r, i) => r.status === 200 && r.idx === String(i) && r.text.includes(`data-tile="${i}"`)),
      };
    });
    assert.equal(concurrentCheck.allOk, true);

    // 3. POST JSON round-trip + 512 KiB binary upload SHA-256 verification
    const postCheck = await page.evaluate(async () => {
      const win = document.getElementById('app-frame').contentWindow;
      const jsonRes = await win.fetch('/api/echo', {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'x-demo': 'roundtrip' },
        body: JSON.stringify({ msg: 'hello-p2p', count: 123 }),
      });
      const jsonBody = await jsonRes.json();

      // 512 KiB binary upload (exercises client -> host chunking & backpressure)
      const bin = new Uint8Array(512 * 1024);
      for (let i = 0; i < bin.length; i++) bin[i] = (i * 31 + 7) & 0xff;
      const localDigestBuf = await crypto.subtle.digest('SHA-256', bin);
      const localSha = Array.from(new Uint8Array(localDigestBuf))
        .map((b) => b.toString(16).padStart(2, '0'))
        .join('');

      const binRes = await win.fetch('/api/echo', {
        method: 'PUT',
        headers: { 'content-type': 'application/octet-stream' },
        body: bin,
      });
      const binBody = await binRes.json();

      return { jsonBody, binBody, localSha };
    });

    assert.equal(postCheck.jsonBody.ok, true);
    assert.equal(postCheck.jsonBody.method, 'POST');
    assert.equal(postCheck.jsonBody.customHeader, 'roundtrip');
    assert.deepEqual(postCheck.jsonBody.json, { msg: 'hello-p2p', count: 123 });
    assert.equal(postCheck.binBody.method, 'PUT');
    assert.equal(postCheck.binBody.byteLength, 512 * 1024);
    assert.equal(postCheck.binBody.sha256, postCheck.localSha);

    // 4. Streaming SSE incremental arrival check
    const sseCheck = await page.evaluate(async () => {
      const win = document.getElementById('app-frame').contentWindow;
      return new Promise((resolve, reject) => {
        const events = [];
        const es = new win.EventSource('/api/sse?count=5&interval=45');
        const timer = setTimeout(() => {
          es.close();
          reject(new Error('SSE timeout'));
        }, 5000);
        es.onmessage = (ev) => {
          const data = JSON.parse(ev.data);
          events.push({ seq: data.seq, arrivalMs: performance.now(), done: data.done });
          if (data.done) {
            clearTimeout(timer);
            es.close();
            resolve(events);
          }
        };
        es.onerror = () => {
          clearTimeout(timer);
          es.close();
          reject(new Error('SSE error'));
        };
      });
    });

    assert.equal(sseCheck.length, 5);
    assert.deepEqual(
      sseCheck.map((e) => e.seq),
      [1, 2, 3, 4, 5]
    );
    const sseSpreadMs = sseCheck[4].arrivalMs - sseCheck[0].arrivalMs;
    assert.ok(
      sseSpreadMs >= 100,
      `Expected SSE chunks to stream incrementally (>=100ms spread), got ${sseSpreadMs.toFixed(1)}ms`
    );

    // 5. 10 MiB binary download bit-exact SHA-256 verification
    const blobCheck = await page.evaluate(async () => {
      const win = document.getElementById('app-frame').contentWindow;
      const t0 = performance.now();
      const res = await win.fetch('/api/blob?mb=10');
      const expectedSha = res.headers.get('x-blob-sha256');
      const expectedBytes = Number(res.headers.get('x-blob-bytes'));
      const buf = await res.arrayBuffer();
      const elapsedMs = performance.now() - t0;
      const digestBuf = await crypto.subtle.digest('SHA-256', buf);
      const actualSha = Array.from(new Uint8Array(digestBuf))
        .map((b) => b.toString(16).padStart(2, '0'))
        .join('');
      return {
        status: res.status,
        expectedBytes,
        actualBytes: buf.byteLength,
        expectedSha,
        actualSha,
        elapsedMs,
      };
    });

    assert.equal(blobCheck.status, 200);
    assert.equal(blobCheck.actualBytes, 10 * 1024 * 1024);
    assert.equal(blobCheck.actualBytes, blobCheck.expectedBytes);
    assert.equal(blobCheck.actualSha, blobCheck.expectedSha);

    // 6. Status codes & redirect rewriting (302, 204, HEAD, 404)
    const statusCheck = await page.evaluate(async () => {
      const win = document.getElementById('app-frame').contentWindow;
      const r302 = await win.fetch('/api/redirect');
      const r302Json = await r302.json();
      const r204 = await win.fetch('/api/empty');
      const rHead = await win.fetch('/api/head', { method: 'HEAD' });
      const r404 = await win.fetch('/api/missing');
      return {
        r302Url: r302.url,
        r302Json,
        r204Status: r204.status,
        r204Header: r204.headers.get('x-empty'),
        rHeadStatus: rHead.status,
        rHeadOk: rHead.headers.get('x-head-ok'),
        r404Status: r404.status,
        r404Header: r404.headers.get('x-demo-status'),
      };
    });

    assert.equal(statusCheck.r302Json.redirected, true);
    assert.equal(statusCheck.r302Json.ok, '1');
    assert.ok(statusCheck.r302Url.startsWith(viewer.origin));
    assert.equal(statusCheck.r204Status, 204);
    assert.equal(statusCheck.r204Header, 'true');
    assert.equal(statusCheck.rHeadStatus, 200);
    assert.equal(statusCheck.rHeadOk, '1');
    assert.equal(statusCheck.r404Status, 404);
    assert.equal(statusCheck.r404Header, 'missing');

    // 7. Live WebSocket echo (text + binary) over WebRTC tunnel
    const wsCheck = await page.evaluate(async () => {
      const win = document.getElementById('app-frame').contentWindow;
      return new Promise((resolve, reject) => {
        const ws = new win.WebSocket(`ws://${win.location.host}/ws`);
        ws.binaryType = 'arraybuffer';
        const timer = setTimeout(() => reject(new Error('WS timeout')), 5000);
        const received = {};
        ws.onopen = () => {
          ws.send('hello-ws-p2p');
          ws.send(new Uint8Array([10, 20, 30, 40, 255]));
        };
        ws.onmessage = (ev) => {
          if (typeof ev.data === 'string') {
            received.text = ev.data;
          } else {
            received.binary = Array.from(new Uint8Array(ev.data));
          }
          if (received.text && received.binary) {
            clearTimeout(timer);
            ws.close();
            resolve(received);
          }
        };
        ws.onerror = () => {
          clearTimeout(timer);
          reject(new Error('WS error'));
        };
      });
    });

    assert.equal(wsCheck.text, 'echo:hello-ws-p2p');
    assert.deepEqual(wsCheck.binary, [10, 20, 30, 40, 255]);

    // 8. Verify ZERO direct requests to demo server from browser & minimal signaling bytes
    assert.equal(
      directDemoHits.length,
      0,
      `Browser hit demo server directly: ${directDemoHits.join(', ')}`
    );
    assert.equal(consoleErrors.length, 0, `Page errors: ${consoleErrors.join('; ')}`);
    assert.ok(demo.getRequestCount() >= 40, 'Demo server must have served all proxied requests');

    if (viewer.signalStats) {
      assert.ok(
        viewer.signalStats.bytes < 16384,
        `Signaling carried too many bytes (${viewer.signalStats.bytes}); expected only encrypted SDP`
      );
    }

    const mbps = (10 / (blobCheck.elapsedMs / 1000)).toFixed(1);
    console.log(
      `PASS [${modeLabel}] connect=${connectMs.toFixed(0)}ms | 30-assets=${concurrentCheck.elapsedMs.toFixed(0)}ms | 10MB=${blobCheck.elapsedMs.toFixed(0)}ms (${mbps} MB/s, SHA-256 verified) | SSE spread=${sseSpreadMs.toFixed(0)}ms | WS=ok | directDemoHits=0 | signalBytes=${viewer.signalStats ? viewer.signalStats.bytes : 'public-mqtt'}`
    );
  } finally {
    await context.close();
    host.close();
    await viewer.close();
    await demo.close();
  }
}

async function runManualZeroRelayTest(browser) {
  const demo = await startDemoServer();
  const viewer = await startStaticViewerServer({ host: 'localhost', port: 0, enableLocalSignal: false });
  const manual = await startManualHost({ targetHost: '127.0.0.1', targetPort: demo.port, iceServers: [] });

  const context = await browser.newContext();
  const page = await context.newPage();

  const directHits = [];
  page.on('request', (req) => {
    if (req.url().includes(`:${demo.port}`)) directHits.push(req.url());
  });

  try {
    const shareUrl = manual.buildShareUrl(`${viewer.origin}/`);
    await page.goto(shareUrl, { waitUntil: 'domcontentloaded' });

    // Wait for manual answer code to appear in UI
    const answerCode = await page.waitForFunction(
      () => {
        const el = document.getElementById('answer-output');
        return el && el.value && el.value.length > 50 ? el.value : null;
      },
      null,
      { timeout: 10000 }
    );

    await manual.acceptAnswer(await answerCode.jsonValue());

    await page.waitForFunction(
      () => {
        const frame = document.getElementById('app-frame');
        return (
          window.__p2p?.state === 'connected' &&
          frame &&
          !frame.hidden &&
          frame.contentWindow?.__demoAppLoaded === true
        );
      },
      null,
      { timeout: 10000 }
    );

    const echo = await page.evaluate(async () => {
      const win = document.getElementById('app-frame').contentWindow;
      const r = await win.fetch('/api/echo', {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ mode: 'manual-offline' }),
      });
      return r.json();
    });

    assert.equal(echo.ok, true);
    assert.deepEqual(echo.json, { mode: 'manual-offline' });
    assert.equal(directHits.length, 0);
    console.log('PASS [manual zero-relay copy/paste SDP] offline P2P + SW proxy verified | directDemoHits=0');
  } finally {
    await context.close();
    manual.close();
    await viewer.close();
    await demo.close();
  }
}

async function runMultiPeerAnd502Test(browser) {
  const demo = await startDemoServer();
  const viewer = await startStaticViewerServer({ host: 'localhost', port: 0, enableLocalSignal: true });
  const host = await startHost({
    targetHost: '127.0.0.1',
    targetPort: demo.port,
    signalUrl: viewer.signalUrl,
    iceServers: [],
  });

  const ctx1 = await browser.newContext();
  const ctx2 = await browser.newContext();
  const p1 = await ctx1.newPage();
  const p2 = await ctx2.newPage();

  try {
    const shareUrl = host.buildShareUrl(`${viewer.origin}/`);
    await Promise.all([
      p1.goto(shareUrl, { waitUntil: 'domcontentloaded' }),
      p2.goto(shareUrl, { waitUntil: 'domcontentloaded' }),
    ]);

    const waitReady = (p) =>
      p.waitForFunction(
        () =>
          window.__p2p?.state === 'connected' &&
          document.getElementById('app-frame')?.contentWindow?.__demoAppLoaded === true,
        null,
        { timeout: 15000 }
      );
    await Promise.all([waitReady(p1), waitReady(p2)]);

    const [r1, r2] = await Promise.all([
      p1.evaluate(() =>
        document.getElementById('app-frame').contentWindow
          .fetch('/api/echo', {
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            body: JSON.stringify({ peer: 1 }),
          })
          .then((r) => r.json())
      ),
      p2.evaluate(() =>
        document.getElementById('app-frame').contentWindow
          .fetch('/api/echo', {
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            body: JSON.stringify({ peer: 2 }),
          })
          .then((r) => r.json())
      ),
    ]);

    assert.deepEqual(r1.json, { peer: 1 });
    assert.deepEqual(r2.json, { peer: 2 });
    assert.equal(host.getStats().activePeers, 2);

    // Stop demo server to verify clean 502 Bad Gateway without dropping WebRTC tunnel
    await demo.close();
    const status502 = await p1.evaluate(() =>
      document.getElementById('app-frame').contentWindow.fetch('/api/echo').then((r) => r.status)
    );
    assert.equal(status502, 502);
    assert.equal(
      await p1.evaluate(() => window.__p2p.state),
      'connected'
    );

    console.log('PASS [multi-peer + 502 resilience] 2 concurrent browser peers & clean 502 verified');
  } finally {
    await ctx1.close();
    await ctx2.close();
    host.close();
    await viewer.close();
    try { await demo.close(); } catch {}
  }
}

/** Two people's links open in one browser. They share an origin and a service worker, and must not mix. */
async function runSeveralLinksTest(browser) {
  const viewer = await startStaticViewerServer({ host: 'localhost', port: 0, enableLocalSignal: true });
  const apps = await Promise.all(
    ['one', 'two'].map(async (name) => {
      const posts = [];
      const server = http.createServer((req, res) => {
        const { pathname } = new URL(req.url, 'http://app');
        if (pathname === '/api/name') return res.end(name);
        if (pathname === '/api/post') {
          let body = '';
          req.on('data', (d) => (body += d)).on('end', () => { posts.push(body); res.end(name); });
          return;
        }
        if (pathname === '/api/ticks') {
          res.writeHead(200, { 'content-type': 'text/event-stream' });
          const timer = setInterval(() => res.write(`data: ${name}\n\n`), 40);
          res.on('close', () => clearInterval(timer));
          return;
        }
        if (pathname === '/worker.js') {
          res.writeHead(200, { 'content-type': 'text/javascript' });
          return res.end(`fetch('/api/name').then((r) => r.text()).then((t) => postMessage(t))`);
        }
        res.writeHead(200, { 'content-type': 'text/html' });
        res.end(`<title>${name}</title><h1>${name}</h1><p>${pathname}</p><a href="/next">next</a>`);
      });
      await new Promise((ok) => server.listen(0, '127.0.0.1', ok));
      const host = await startHost({
        targetHost: '127.0.0.1',
        targetPort: server.address().port,
        signalUrl: viewer.signalUrl,
        iceServers: [],
      });
      return { name, posts, server, host };
    })
  );
  const context = await browser.newContext();
  const inApp = (page, fn, arg) =>
    page.evaluate(
      ([src, a]) => {
        const win = document.getElementById('app-frame').contentWindow;
        return new Function('win', 'arg', `return (${src})(win, arg)`)(win, a);
      },
      [String(fn), arg]
    );
  const showing = (page, name, path) =>
    page.waitForFunction(
      ([n, p]) => {
        const doc = document.getElementById('app-frame').contentDocument;
        return doc?.readyState === 'complete' && doc.querySelector('h1')?.textContent === n && doc.querySelector('p').textContent === p;
      },
      [name, path],
      { timeout: 8000 }
    );
  const names = (pages) =>
    Promise.all(pages.map((p) => inApp(p, (win) => win.fetch('/api/name').then((r) => r.text()))));

  try {
    const pages = await Promise.all(apps.map(() => context.newPage()));
    // Both at the same moment, then each on its own
    await Promise.all(pages.map((p, i) => p.goto(apps[i].host.buildShareUrl(`${viewer.origin}/`))));
    await Promise.all(pages.map((p, i) => showing(p, apps[i].name, '/')));
    assert.deepEqual(await names(pages), ['one', 'two']);
    for (const p of pages) assert.ok(!p.url().includes('p2p='), 'the link in the address bar stays as it was sent');

    for (let i = 0; i < 5; i++) {
      await Promise.all(
        pages.map((p, k) => inApp(p, (win, body) => win.fetch('/api/post', { method: 'POST', body }).then((r) => r.text()), `${k}`))
      );
    }
    assert.deepEqual(apps.map((a) => a.posts.join('')), ['00000', '11111'], 'posts reach their own server');

    const ticks = await Promise.all(
      pages.map((p) =>
        inApp(p, (win) => {
          win.got = [];
          new win.EventSource('/api/ticks').onmessage = (e) => win.got.push(e.data);
          return new Promise((ok) => {
            const w = new win.Worker('/worker.js');
            w.onmessage = (e) => ok(e.data);
          });
        })
      )
    );
    assert.deepEqual(ticks, ['one', 'two'], 'a Web Worker talks to its own server');
    const before = await Promise.all(pages.map((p) => inApp(p, (win) => win.got.length)));
    await new Promise((ok) => setTimeout(ok, 300));
    const after = await Promise.all(pages.map((p) => inApp(p, (win) => [win.got.length, [...new Set(win.got)].join()])));
    after.forEach(([n, who], i) => {
      assert.ok(n > before[i], 'the live stream keeps going');
      assert.equal(who, apps[i].name);
    });

    // Only Chrome can tell two pages apart that go to the same path in the same instant
    const everyone = async (fn, path) => {
      const go = async (p, i) => { await inApp(p, fn); await showing(p, apps[i].name, path); };
      if (ENGINE === 'chromium') return Promise.all(pages.map(go));
      for (const [i, p] of pages.entries()) await go(p, i);
    };
    await everyone((win) => win.document.querySelector('a').click(), '/next');
    await everyone((win) => { win.document.querySelector('p').textContent = ''; win.location.reload(); }, '/next');
    await everyone((win) => { win.location.href = '/third'; }, '/third');
    await everyone((win) => win.history.back(), '/next');
    await everyone((win) => win.history.back(), '/');
    assert.deepEqual(await names(pages), ['one', 'two']);

    // The browser stops an idle worker, which then has to find everyone again
    if (ENGINE === 'chromium') {
      const cdp = await context.newCDPSession(pages[0]);
      await cdp.send('ServiceWorker.enable');
      await cdp.send('ServiceWorker.stopAllWorkers');
      assert.deepEqual(await names(pages), ['one', 'two'], 'after the worker restarted');
      await cdp.send('ServiceWorker.stopAllWorkers');
    }
    await everyone((win) => win.document.querySelector('a').click(), '/next');

    // Closing the newest leaves the other alone
    await pages[1].close();
    assert.deepEqual(await names([pages[0]]), ['one']);
    console.log('PASS [several links] 2 links in one browser each keep to their own server');
  } finally {
    await context.close();
    for (const a of apps) { a.host.close(); a.server.closeAllConnections(); a.server.close(); }
    await viewer.close();
  }
}

/** Does the same things on the server itself and through a link, and compares which cookies arrive. */
async function runSignInTest(browser) {
  const seen = [];
  const server = http.createServer((req, res) => {
    const { pathname } = new URL(req.url, 'http://app');
    const cookie = req.headers.cookie || '';
    if (pathname !== '/favicon.ico') seen.push(`${req.method} ${pathname} [${cookie.split('; ').sort().join('; ')}]`);
    const user = /(?:^|; )sid=(\w+)/.exec(cookie)?.[1];
    if (pathname === '/login') {
      let body = '';
      req.on('data', (d) => (body += d)).on('end', () => {
        const name = new URLSearchParams(body).get('user');
        res.setHeader('set-cookie', [
          `sid=${name}; Path=/; HttpOnly; Secure; SameSite=Lax`,
          `csrf=token-${name}; Path=/; Max-Age=3600`,
          'area=1; Path=/admin; HttpOnly',
          'note=1; Path=/admin',
        ]);
        res.writeHead(302, { location: '/admin/home' });
        res.end();
      });
      return;
    }
    if (pathname === '/logout') {
      res.setHeader('set-cookie', ['sid=; Path=/; Expires=Thu, 01 Jan 1970 00:00:00 GMT', 'csrf=; Path=/; Max-Age=0']);
      return res.end('bye');
    }
    if (pathname.startsWith('/api/')) return res.end(cookie);
    res.writeHead(200, { 'content-type': 'text/html' });
    res.end(`<h1>${user || 'nobody'}</h1><script>window.atStart = document.cookie</script>
      <form method="post" action="/login"><input name="user"></form>`);
  });
  const upgrades = [];
  const live = [];
  server.on('upgrade', (req, socket) => {
    live.push(socket);
    upgrades.push({ cookie: (req.headers.cookie || '').split('; ').sort().join('; '), origin: req.headers.origin });
    const accept = crypto.createHash('sha1').update(`${req.headers['sec-websocket-key']}258EAFA5-E914-47DA-95CA-C5AB0DC85B11`).digest('base64');
    socket.on('error', () => {});
    socket.write(`HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\n\r\n`);
  });
  await new Promise((ok) => server.listen(0, 'localhost', ok));
  const { port } = server.address();
  const viewer = await startStaticViewerServer({ host: 'localhost', port: 0, enableLocalSignal: true });
  const host = await startHost({ targetPort: port, signalUrl: viewer.signalUrl, iceServers: [] });
  const link = host.buildShareUrl(viewer.origin);
  const contexts = [];
  const open = async (url) => {
    const context = await browser.newContext();
    contexts.push(context);
    const page = await context.newPage();
    await page.goto(url);
    return page;
  };
  const appOf = async (page) => {
    if (!page.url().includes('#')) return page.mainFrame();
    await page.waitForFunction(() => document.getElementById('app-frame').contentDocument?.querySelector('h1'), null, { timeout: 8000 });
    return page.frame({ url: (u) => u.hash === '' && u.origin === new URL(page.url()).origin });
  };
  const userIs = async (page, name) => {
    for (let i = 0; i < 100; i++) {
      const now = await (await appOf(page)).evaluate(() => document.querySelector('h1')?.textContent).catch(() => null);
      if (now === name) return;
      await new Promise((ok) => setTimeout(ok, 50));
    }
    assert.fail(`${name} is not who the page shows`);
  };
  const signIn = async (page, name) => {
    await (await appOf(page)).evaluate((n) => {
      document.querySelector('input').value = n;
      document.querySelector('form').submit();
    }, name);
    await userIs(page, name);
  };

  const steps = async (page) => {
    await userIs(page, 'nobody');
    seen.length = 0;
    upgrades.length = 0;
    await signIn(page, 'ana');
    const inPage = await (await appOf(page)).evaluate(async () => {
      const get = (path, init) => fetch(path, init).then((r) => r.text()).then((t) => t.split('; ').sort().join('; '));
      const out = { atStart: window.atStart.split('; ').sort().join('; ') };
      out.folder = await get('/admin/../api/one');
      document.cookie = 'mine=1; path=/';
      document.cookie = 'near=1';
      out.own = await get('/api/two');
      await get('/admin/data');
      document.cookie = 'mine=; path=/; max-age=0';
      document.cookie = 'sid=forged; path=/';
      out.removed = await get('/api/three');
      out.omit = await get('/api/four', { credentials: 'omit' });
      out.many = new Set(await Promise.all(Array.from({ length: 40 }, () => get('/api/many')))).size;
      const ws = new WebSocket(`ws://${location.host}/admin/live`);
      await new Promise((ok, no) => { ws.onopen = ok; ws.onerror = ws.onclose = no; });
      out.logout = await get('/logout');
      out.after = await get('/api/five');
      out.atEnd = document.cookie;
      return out;
    });
    return { inPage, seen: [...seen], upgrades: upgrades.map((u) => u.cookie) };
  };

  try {
    const direct = await steps(await open(`http://localhost:${port}/`));
    const page = await open(link);
    assert.deepEqual(await steps(page), direct);
    assert.equal(direct.inPage.own, 'csrf=token-ana; mine=1; sid=ana');
    assert.equal(upgrades[0].origin, `http://localhost:${port}`);

    // Two people at once, and a reload
    const other = await open(link);
    await Promise.all([signIn(page, 'bo'), signIn(other, 'cy')]);
    await Promise.all([page.reload(), other.reload()]);
    await Promise.all([userIs(page, 'bo'), userIs(other, 'cy')]);
    await userIs(await open(link), 'nobody');

    // Another tab of the same browser is signed in too
    const tab = await page.context().newPage();
    await tab.goto(link);
    await userIs(tab, 'bo');

    // A form on another website can't act for them, but one of the app's own can, also when it hides where it is
    const elsewhere = `http://127.0.0.1:${viewer.port}/_p2p/protocol.js`;
    for (const [from, policy, cookies] of [
      [elsewhere, 'origin', ''],
      [elsewhere, 'no-referrer', ''],
      [new URL('/admin/home', viewer.origin).href, 'no-referrer', 'area=1; csrf=token-bo; note=1; sid=bo'],
    ]) {
      const sender = await page.context().newPage();
      await sender.goto(from);
      seen.length = 0;
      await sender.evaluate(([action, content]) => {
        document.head.append(Object.assign(document.createElement('meta'), { name: 'referrer', content }));
        const form = Object.assign(document.createElement('form'), { method: 'post', action });
        document.body.append(form);
        form.submit();
      }, [new URL('/admin/transfer', viewer.origin).href, policy]);
      for (let i = 0; i < 100 && !seen.length; i++) await new Promise((ok) => setTimeout(ok, 50));
      assert.deepEqual(seen, [`POST /admin/transfer [${cookies}]`], `${from} ${policy}`);
      await sender.close();
    }
    console.log('PASS [sign in] the server gets the same cookies as without a tunnel, per guest, also after a reload');
  } finally {
    for (const context of contexts) await context.close();
    host.close();
    for (const socket of live) socket.destroy();
    server.closeAllConnections();
    server.close();
    await viewer.close();
  }
}

/** A dev server on `localhost`, which on a Mac is ::1 only and is what Vite does, and Ctrl+C while someone still has the link open. */
async function runCliTest(browser) {
  const server = http.createServer((req, res) => {
    res.writeHead(200, { 'content-type': 'text/html' });
    res.end('<h1>on localhost</h1>');
  });
  await new Promise((ok) => server.listen(0, 'localhost', ok));
  const bin = path.join(import.meta.dirname, '..', 'bin', 'p2p-localhost.mjs');
  const start = async (...args) => {
    const child = spawn(process.execPath, [bin, String(server.address().port), '--local-signal', ...args]);
    let out = '';
    for (const s of [child.stdout, child.stderr]) s.on('data', (d) => (out += d));
    for (let i = 0; i < 100 && !out.includes('Viewer:') && child.exitCode === null; i++) await new Promise((ok) => setTimeout(ok, 50));
    return { child, link: out.match(/Share URL:\s+(\S+)/)?.[1], out };
  };
  const [a, b] = await Promise.all([start(), start()]);
  const context = await browser.newContext();
  try {
    assert.ok(a.link && b.link, `two shares with no port given both start\n${a.out}${b.out}`);
    assert.notEqual(new URL(a.link).port, new URL(b.link).port);
    const page = await context.newPage();
    await page.goto(a.link);
    await page.waitForFunction(() => document.getElementById('app-frame').contentDocument?.querySelector('h1')?.textContent === 'on localhost', null, { timeout: 8000 });
    const idle = net.connect(new URL(a.link).port, '127.0.0.1');
    idle.on('error', () => {});
    const exited = new Promise((ok) => a.child.on('exit', () => ok(true)));
    a.child.kill('SIGINT');
    assert.ok(await Promise.race([exited, new Promise((ok) => setTimeout(ok, 3000, false))]), 'stops while a guest is connected');
    console.log('PASS [cli] shares a server on localhost, finds a free viewer port, and stops with a guest connected');
  } finally {
    await context.close();
    for (const { child } of [a, b]) child.kill('SIGKILL');
    server.closeAllConnections();
    server.close();
  }
}

async function main() {
  const executablePath = ENGINE === 'chromium' ? findChromiumExecutable() : undefined;
  const browser = await playwright[ENGINE].launch({ executablePath, headless: true });
  try {
    const parts = {
      core: () => runCoreSuite(browser, { modeLabel: 'local-signal', usePublicMqtt: false }),
      peers: () => runMultiPeerAnd502Test(browser),
      links: () => runSeveralLinksTest(browser),
      signin: () => runSignInTest(browser),
      cli: () => runCliTest(browser),
      manual: () => runManualZeroRelayTest(browser),
      public: () => !process.env.SKIP_PUBLIC_SIGNAL && runCoreSuite(browser, { modeLabel: 'public-mqtt-wss', usePublicMqtt: true }),
    };
    const only = process.env.ONLY?.split(',');
    for (const [name, run] of Object.entries(parts)) if (!only || only.includes(name)) await run();
  } finally {
    await browser.close();
    cleanupWebRtc();
  }
}

if (process.argv[1] && new URL(import.meta.url).pathname === process.argv[1]) {
  main().catch((err) => {
    console.error(err);
    process.exit(1);
  });
}
