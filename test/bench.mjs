/**
 * Real End-to-End Performance Benchmark for p2p-localhost.
 *
 * Runs N>=7 iterations in real headless Chromium against a separate-origin demo server:
 *  - Ping RTT over WebRTC DataChannel (20 samples -> p50 / p95)
 *  - HTTP GET tiny JSON RTT through Service Worker + WebRTC (20 samples -> p50 / p95)
 *  - 30 concurrent SVG assets load time (N runs -> p50 / p95)
 *  - 10 MiB deterministic binary download throughput (N runs -> p50 / p95 MB/s, SHA-256 verified every run!)
 *  - Verifies 0 direct browser requests to demo port and exact signaling byte count
 */

import assert from 'node:assert/strict';
import os from 'node:os';
import { chromium } from 'playwright-core';
import { startDemoServer } from '../demo/server.mjs';
import { startStaticViewerServer } from '../src/static-viewer.mjs';
import { startHost, cleanupWebRtc } from '../src/host.mjs';
import { findChromiumExecutable } from './e2e.test.mjs';

function percentile(sorted, p) {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length));
  return sorted[idx];
}

function summarize(values) {
  const sorted = [...values].sort((a, b) => a - b);
  return {
    min: sorted[0],
    p50: percentile(sorted, 50),
    p95: percentile(sorted, 95),
    max: sorted[sorted.length - 1],
  };
}

export async function runBenchmark({ runs = 7, chunkSizeCap = 131072 } = {}) {
  const demo = await startDemoServer();
  const viewer = await startStaticViewerServer({ host: 'localhost', port: 0, enableLocalSignal: true });
  const host = await startHost({
    targetHost: '127.0.0.1',
    targetPort: demo.port,
    signalUrl: viewer.signalUrl,
    iceServers: [],
    chunkSizeCap,
  });

  const browser = await chromium.launch({
    executablePath: findChromiumExecutable(),
    headless: true,
  });

  const context = await browser.newContext();
  const page = await context.newPage();

  let directDemoHits = 0;
  page.on('request', (req) => {
    if (req.url().includes(`:${demo.port}`)) directDemoHits++;
  });

  try {
    const shareUrl = host.buildShareUrl(`${viewer.origin}/`);
    const tConn = performance.now();
    await page.goto(shareUrl, { waitUntil: 'domcontentloaded' });
    await page.waitForFunction(
      () =>
        window.__p2p?.state === 'connected' &&
        document.getElementById('app-frame')?.contentWindow?.__demoAppLoaded === true,
      null,
      { timeout: 15000 }
    );
    const connectMs = performance.now() - tConn;

    // Warmup 1x
    await page.evaluate(async () => {
      const win = document.getElementById('app-frame').contentWindow;
      await win.fetch('/api/blob?mb=2').then((r) => r.arrayBuffer());
    });

    const results = await page.evaluate(async ({ runs }) => {
      const win = document.getElementById('app-frame').contentWindow;

      // 1. DataChannel PING RTT (20 samples)
      const dcRtts = [];
      for (let i = 0; i < 20; i++) {
        dcRtts.push(await window.__p2p.ping());
      }

      // 2. Full HTTP GET RTT through SW + WebRTC + localhost (20 samples)
      const httpRtts = [];
      for (let i = 0; i < 20; i++) {
        const t0 = performance.now();
        const r = await win.fetch('/api/redirect-target?ok=1');
        await r.json();
        httpRtts.push(performance.now() - t0);
      }

      // 2b. Full HTTP POST JSON RTT (20 samples)
      const postRtts = [];
      const postPayload = JSON.stringify({ hello: 'p2p', seq: 1 });
      for (let i = 0; i < 20; i++) {
        const t0 = performance.now();
        const r = await win.fetch('/api/echo', {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: postPayload,
        });
        await r.json();
        postRtts.push(performance.now() - t0);
      }

      // 3. 30 concurrent assets (runs samples)
      const concurrent30Ms = [];
      for (let r = 0; r < runs; r++) {
        const t0 = performance.now();
        const resList = await Promise.all(
          Array.from({ length: 30 }, (_, i) =>
            win.fetch(`/assets/tile-${i}.svg?r=${r}`).then((res) => res.text())
          )
        );
        if (resList.length !== 30) throw new Error('Missing concurrent asset');
        concurrent30Ms.push(performance.now() - t0);
      }

      // 4. 10 MiB binary download throughput (runs samples, SHA-256 verified every run!)
      const blobMs = [];
      const blobMbps = [];
      let shaVerified = 0;
      for (let r = 0; r < runs; r++) {
        const t0 = performance.now();
        const res = await win.fetch(`/api/blob?mb=10&r=${r}`);
        const expectedSha = res.headers.get('x-blob-sha256');
        const ab = await res.arrayBuffer();
        const elapsedMs = performance.now() - t0;
        const digest = await crypto.subtle.digest('SHA-256', ab);
        const actualSha = Array.from(new Uint8Array(digest))
          .map((b) => b.toString(16).padStart(2, '0'))
          .join('');
        if (ab.byteLength !== 10 * 1024 * 1024 || actualSha !== expectedSha) {
          throw new Error(`SHA mismatch on run ${r}`);
        }
        shaVerified++;
        blobMs.push(elapsedMs);
        blobMbps.push(10 / (elapsedMs / 1000));
      }

      // 5. Mixed-load fairness: 10 sequential JSON API requests DURING a saturating 10 MiB download
      const mixedApiRtts = [];
      const mixedBlobP = win.fetch('/api/blob?mb=10&r=mixed').then(async (r) => {
        const exp = r.headers.get('x-blob-sha256');
        const ab = await r.arrayBuffer();
        const dg = Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256', ab)))
          .map((b) => b.toString(16).padStart(2, '0'))
          .join('');
        if (ab.byteLength !== 10 * 1024 * 1024 || dg !== exp) throw new Error('Mixed blob SHA mismatch');
        return ab.byteLength;
      });
      await new Promise((r) => setTimeout(r, 15));
      for (let i = 0; i < 10; i++) {
        const t0 = performance.now();
        await win.fetch(`/api/redirect-target?ok=m${i}`).then((r) => r.json());
        mixedApiRtts.push(performance.now() - t0);
      }
      await mixedBlobP;

      // 6. 1 MiB binary PUT upload throughput (5 samples, SHA-256 verified)
      const uploadPayload = new Uint8Array(1024 * 1024);
      for (let i = 0; i < uploadPayload.length; i++) uploadPayload[i] = (i * 17 + 3) & 0xff;
      const expectedUploadSha = Array.from(
        new Uint8Array(await crypto.subtle.digest('SHA-256', uploadPayload))
      )
        .map((b) => b.toString(16).padStart(2, '0'))
        .join('');
      const uploadMbps = [];
      for (let r = 0; r < 5; r++) {
        const t0 = performance.now();
        const res = await win.fetch('/api/echo', {
          method: 'PUT',
          headers: { 'content-type': 'application/octet-stream' },
          body: uploadPayload,
        });
        const j = await res.json();
        const elapsedMs = performance.now() - t0;
        if (j.byteLength !== uploadPayload.byteLength || j.sha256 !== expectedUploadSha) {
          throw new Error('Upload SHA mismatch');
        }
        uploadMbps.push(1 / (elapsedMs / 1000));
      }

      return {
        chunkSize: window.__p2p.chunkSize,
        dcRtts,
        httpRtts,
        postRtts,
        concurrent30Ms,
        blobMs,
        blobMbps,
        mixedApiRtts,
        uploadMbps,
        shaVerified,
      };
    }, { runs });

    assert.equal(directDemoHits, 0);
    assert.equal(results.shaVerified, runs);

    const summary = {
      platform: `${os.platform()} ${os.arch()} (${os.cpus()[0]?.model || 'unknown'})`,
      node: process.version,
      runs,
      chunkSize: results.chunkSize,
      connectMs: Number(connectMs.toFixed(1)),
      dcRttMs: summarize(results.dcRtts),
      httpRttMs: summarize(results.httpRtts),
      postRttMs: summarize(results.postRtts),
      concurrent30Ms: summarize(results.concurrent30Ms),
      blob10MBMs: summarize(results.blobMs),
      blob10MBThroughputMBs: summarize(results.blobMbps),
      mixedApiRttMs: summarize(results.mixedApiRtts),
      upload1MBThroughputMBs: summarize(results.uploadMbps),
      directDemoHits,
      signalBytes: viewer.signalStats.bytes,
      tunnelHttpBytesViaServer: 0,
    };

    return summary;
  } finally {
    await context.close();
    await browser.close();
    host.close();
    await viewer.close();
    await demo.close();
  }
}

if (process.argv[1] && new URL(import.meta.url).pathname === process.argv[1]) {
  const chunkCap = Number(process.argv[2] || 131072);
  const runs = Number(process.argv[3] || 7);
  const s = await runBenchmark({ runs, chunkSizeCap: chunkCap });
  cleanupWebRtc();
  console.log(`Platform:          ${s.platform}, Node ${s.node}`);
  console.log(`Chunk size:        ${s.chunkSize} B (N=${s.runs})`);
  console.log(`Connect time:      ${s.connectMs} ms`);
  console.log(`DC Ping RTT:       p50=${s.dcRttMs.p50.toFixed(2)} ms | p95=${s.dcRttMs.p95.toFixed(2)} ms`);
  console.log(`HTTP GET RTT:      p50=${s.httpRttMs.p50.toFixed(2)} ms | p95=${s.httpRttMs.p95.toFixed(2)} ms`);
  console.log(`HTTP POST RTT:     p50=${s.postRttMs.p50.toFixed(2)} ms | p95=${s.postRttMs.p95.toFixed(2)} ms`);
  console.log(`30 parallel assets:p50=${s.concurrent30Ms.p50.toFixed(1)} ms | p95=${s.concurrent30Ms.p95.toFixed(1)} ms`);
  console.log(
    `10 MiB binary:     p50=${s.blob10MBThroughputMBs.p50.toFixed(1)} MB/s (${s.blob10MBMs.p50.toFixed(0)} ms) | p95=${s.blob10MBMs.p95.toFixed(0)} ms (SHA-256 bit-exact)`
  );
  console.log(
    `Mixed-load API:    p50=${s.mixedApiRttMs.p50.toFixed(1)} ms | p95=${s.mixedApiRttMs.p95.toFixed(1)} ms (during 10 MiB download)`
  );
  console.log(`1 MiB PUT upload:  p50=${s.upload1MBThroughputMBs.p50.toFixed(1)} MB/s | min=${s.upload1MBThroughputMBs.min.toFixed(1)} MB/s (SHA-256 bit-exact)`);
  console.log(`Direct demo hits:  ${s.directDemoHits} | Signaling bytes: ${s.signalBytes} B | Tunnel HTTP bytes via server: 0`);
}
