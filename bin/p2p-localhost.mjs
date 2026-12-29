#!/usr/bin/env node
/**
 * p2p-localhost CLI
 *
 * Usage:
 *   p2p-localhost <port> [options]
 *
 * Examples:
 *   p2p-localhost 3000
 *   p2p-localhost 3000 --viewer https://you.github.io/p2p-localhost/
 *   p2p-localhost 3000 --manual
 *   p2p-localhost 3000 --local-signal
 */

import fs from 'node:fs';
import readline from 'node:readline';
import { startHost, startManualHost } from '../src/host.mjs';
import { startStaticViewerServer } from '../src/static-viewer.mjs';

const PKG_VERSION = JSON.parse(
  fs.readFileSync(new URL('../package.json', import.meta.url), 'utf8')
).version;

function parseArgs(argv) {
  const opts = {
    port: null,
    targetHost: 'localhost', // like a browser: Vite and others listen on ::1 only
    viewerUrl: process.env.P2P_LOCALHOST_VIEWER || null,
    localViewer: false,
    viewerPort: null,
    signalUrl: null,
    localSignal: false,
    turnUrl: process.env.P2P_LOCALHOST_TURN_URL || null,
    turnUser: process.env.P2P_LOCALHOST_TURN_USER || null,
    turnPass: process.env.P2P_LOCALHOST_TURN_PASS || null,
    manual: false,
    quiet: false,
    version: false,
    help: false,
  };

  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === '-h' || a === '--help') {
      opts.help = true;
    } else if (a === '-v' || a === '--version') {
      opts.version = true;
    } else if (a === '--manual') {
      opts.manual = true;
    } else if (a === '--local-viewer') {
      opts.localViewer = true;
    } else if (a === '--local-signal') {
      opts.localSignal = true;
      opts.localViewer = true;
    } else if (a === '-q' || a === '--quiet') {
      opts.quiet = true;
    } else if (a === '--host' && argv[i + 1]) {
      opts.targetHost = argv[++i];
    } else if (a === '--viewer' && argv[i + 1]) {
      opts.viewerUrl = argv[++i];
    } else if (a === '--viewer-port' && argv[i + 1]) {
      opts.viewerPort = Number(argv[++i]);
    } else if (a === '--signal' && argv[i + 1]) {
      opts.signalUrl = argv[++i];
    } else if (a === '--turn' && argv[i + 1]) {
      opts.turnUrl = argv[++i];
    } else if (a === '--turn-user' && argv[i + 1]) {
      opts.turnUser = argv[++i];
    } else if (a === '--turn-pass' && argv[i + 1]) {
      opts.turnPass = argv[++i];
    } else if (/^\d+$/.test(a) && opts.port === null) {
      opts.port = Number(a);
    }
  }
  return opts;
}

function printHelp() {
  console.log(`p2p-localhost — zero-server localhost tunnel over WebRTC + Service Worker

Usage:
  p2p-localhost <port> [options]

Options:
  --viewer <url>       Your static HTTPS viewer URL (or set P2P_LOCALHOST_VIEWER).
                       If omitted, serves viewer/ locally on http://localhost:<viewer-port>.
  --viewer-port <n>    Port for local static viewer server (default: 4173, or the next free one)
  --host <addr>        Local target hostname (default: localhost)
  --signal <ws-url>    Custom WebSocket signaling URL (default: public MQTT-over-WSS)
  --local-signal       Use built-in local WebSocket signaling on the static viewer (offline test)
  --turn <url>         Optional TURN server URL for symmetric NAT fallback (or P2P_LOCALHOST_TURN_URL)
  --turn-user <user>   Optional TURN username (or P2P_LOCALHOST_TURN_USER)
  --turn-pass <pass>   Optional TURN credential (or P2P_LOCALHOST_TURN_PASS)
  --manual             Zero-relay copy/paste SDP mode (works completely offline / airgapped LAN)
  -q, --quiet          Suppress per-request access logs
  -v, --version        Show version
  -h, --help           Show this help
`);
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  if (opts.version) {
    console.log(PKG_VERSION);
    process.exit(0);
  }
  if (opts.help || !opts.port || Number.isNaN(opts.port)) {
    printHelp();
    process.exit(opts.help ? 0 : 1);
  }

  let staticViewer = null;
  let viewerBase = opts.localViewer ? null : opts.viewerUrl;

  if (!viewerBase) {
    for (let port = opts.viewerPort ?? 4173; !staticViewer; port++) {
      try {
        staticViewer = await startStaticViewerServer({
          host: 'localhost',
          port,
          enableLocalSignal: opts.localSignal,
        });
      } catch (err) {
        // Another share is using it. Only move on if nobody asked for this port.
        if (err.code !== 'EADDRINUSE' || opts.viewerPort !== null || port > 4272) throw err;
      }
    }
    viewerBase = `${staticViewer.origin}/`;
  }

  const log = opts.quiet ? () => {} : (line) => console.log(`  ${line}`);

  if (opts.manual) {
    const manual = await startManualHost({
      targetHost: opts.targetHost,
      targetPort: opts.port,
      onLog: log,
      onPeerConnect: (id, info) => {
        console.log(`\nPeer connected (${id}, chunk=${info.chunkSize}B). Tunnel live.`);
      },
      onPeerDisconnect: (id) => {
        console.log(`\nPeer disconnected (${id}).`);
      },
    });

    console.log(`p2p-localhost -> http://${opts.targetHost}:${opts.port} (manual zero-relay mode)`);
    console.log(`\n1. Open this URL in the browser:\n   ${manual.buildShareUrl(viewerBase)}`);
    console.log('\n2. Paste the answer code shown in the browser and press Enter:');

    const rl = readline.createInterface({ input: process.stdin, output: process.stdout });
    const answerCode = await new Promise((resolve) => rl.question('> ', resolve));
    rl.close();

    await manual.acceptAnswer(answerCode);

    const shutdown = async () => {
      manual.close();
      if (staticViewer) await staticViewer.close();
      process.exit(0);
    };
    process.on('SIGINT', shutdown);
    process.on('SIGTERM', shutdown);
    return;
  }

  const signalUrl = opts.signalUrl || (staticViewer?.signalUrl ?? null);
  const turn = opts.turnUrl
    ? {
        urls: opts.turnUrl,
        ...(opts.turnUser ? { username: opts.turnUser } : {}),
        ...(opts.turnPass ? { credential: opts.turnPass } : {}),
      }
    : null;

  const host = await startHost({
    targetHost: opts.targetHost,
    targetPort: opts.port,
    signalUrl,
    turn,
    onLog: log,
    onPeerConnect: (id, info) => {
      const pairStr = info.candidatePair
        ? ` ${info.candidatePair.local?.type || '?'}/${info.candidatePair.remote?.type || '?'}`
        : '';
      console.log(`Peer connected (${id}${pairStr}, chunk=${info.chunkSize}B)`);
    },
    onPeerDisconnect: (id) => {
      console.log(`Peer disconnected (${id})`);
    },
  });

  const shareUrl = host.buildShareUrl(viewerBase);
  console.log(`p2p-localhost -> http://${opts.targetHost}:${opts.port}`);
  console.log(`Signaling:  ${host.transport} (AES-256-GCM encrypted SDP only; 0 HTTP bytes)`);
  console.log(`Share URL:  ${shareUrl}`);
  if (staticViewer) {
    console.log(`Viewer:     ${staticViewer.origin} (local only — host viewer/ on your own HTTPS domain and pass --viewer <url> or set P2P_LOCALHOST_VIEWER)`);
  }
  console.log('');

  const shutdown = async () => {
    host.close();
    if (staticViewer) await staticViewer.close();
    process.exit(0);
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

main().catch((err) => {
  console.error(`Error: ${err.message}`);
  process.exit(1);
});
