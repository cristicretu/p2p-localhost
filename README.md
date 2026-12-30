<img src=".github/header.webp" alt="p2p-localhost. Show someone your localhost." width="100%">

# p2p-localhost

[![CI](https://github.com/cristicretu/p2p-localhost/actions/workflows/ci.yml/badge.svg)](https://github.com/cristicretu/p2p-localhost/actions/workflows/ci.yml)

Share a local dev server (`localhost:3000`) directly to another browser over WebRTC DataChannels and a browser Service Worker. No tunnel server sees your HTTP bytes, no account, and no bandwidth cap.

## How it works

```
Browser tab (static viewer origin)
  ├── index.html + _p2p/client.js   Holds RTCPeerConnection + ctrl/bulk DataChannels
  ├── sw.js                         Intercepts every same-origin fetch() as a reverse proxy
  └── <iframe src="/">              Renders the proxied app full-bleed
         │
         │  DTLS-encrypted WebRTC DataChannels (ctrl + bulk, 8-byte binary framing)
         ▼
Local CLI (Node 22+ / libdatachannel)
  └── Dual-channel scheduler (p2p-localhost ctrl + p2p-bulk) + HTTP/1.1 & WS bridge -> localhost:<port>
```

1. The local CLI prints a share URL whose fragment (`#r=...&k=...`) holds an ephemeral room ID and 256-bit AES-GCM key. URL fragments are never sent to static hosts.
2. Host and browser exchange ~4 KB of AES-256-GCM encrypted WebRTC SDP/ICE messages via public MQTT-over-WSS relays (HiveMQ, EMQX, and Mosquitto raced in parallel) or completely offline via `--manual` copy/paste SDP. Once the DataChannels open, signaling disconnects.
3. The viewer registers `sw.js` at scope `/`, attaches a `MessageChannel` bridge, and mounts `<iframe src="/">` full-bleed. Every `fetch` (HTML, CSS, JS, images, `POST`/`PUT`/`DELETE`, redirects, SSE `ReadableStream`, large binary files) is multiplexed over the DataChannels to `localhost:<port>` and streamed back to the browser.
4. For `text/html` documents, `sw.js` injects `/_p2p/ws-shim.js` (byte-safe splice after `<head>`) so same-origin WebSockets tunnel over the control DataChannel.

## Comparison

| Feature | p2p-localhost | ngrok | cloudflared | localtunnel |
| --- | --- | --- | --- | --- |
| HTTP bytes touch a relay server | **No (0 B)** | Yes | Yes | Yes |
| Account or API token required | **No** | Yes | Optional | No |
| Bandwidth cap | **None (P2P)** | Plan-limited | Fair use | Shared relay |
| End-to-end encryption | **DTLS + AES-256-GCM SDP** | Terminated at edge | Terminated at edge | Terminated at relay |
| Works completely offline / LAN | **Yes (`--manual`)** | No | No | No |
| Works behind symmetric NAT | Needs `--turn` | Yes | Yes | Yes |
| Supports raw curl / webhooks | No (browser SW) | Yes | Yes | Yes |

## Setup (host your own static viewer once, $0)

To share over the internet, host the static `viewer/` folder (~20 KB of HTML/JS, zero backend routes) on **your own** HTTPS domain once and reuse it for every project. There is intentionally no shared default domain so you control your own origin.

Pick any root-scope HTTPS static host (**do not use a subpath** like `user.github.io/repo/` — browsers restrict Service Worker scope to the subpath, which breaks apps loading `/assets/...` or `/api/...`):

```bash
git clone https://github.com/cristicretu/p2p-localhost.git
cd p2p-localhost

# Cloudflare Pages (free, unlimited static bandwidth)
npx wrangler pages deploy viewer --project-name my-p2p-viewer

# Or Vercel
npx vercel viewer --prod

# Or Netlify
npx netlify deploy --dir=viewer --prod

# Or GitHub Pages (root site <you>.github.io or custom domain via CNAME; keep viewer/.nojekyll)
```

Save your viewer URL in your shell profile (`~/.zshrc` / `~/.bashrc`):

```bash
export P2P_LOCALHOST_VIEWER=https://my-p2p-viewer.pages.dev/
```

The static host only serves those ~20 KB once per browser open. Your `#r=...&k=...` key stays in the URL hash and 100% of HTTP/WebSocket bytes flow peer-to-peer over WebRTC.

## Usage

Requires Node 22+.

```bash
# Share localhost:3000 using P2P_LOCALHOST_VIEWER
npx p2p-localhost 3000

# Or run directly from GitHub before npm publish
npx github:cristicretu/p2p-localhost 3000

# Pass your viewer URL explicitly
npx p2p-localhost 3000 --viewer https://my-p2p-viewer.pages.dev/

# Optional TURN fallback for symmetric NATs / strict corporate firewalls (DTLS still E2E-encrypts bytes)
npx p2p-localhost 3000 --turn turn:turn.example.com:3478 --turn-user <user> --turn-pass <pass>

# 100% offline / airgapped LAN mode (zero external signaling or STUN servers)
npx p2p-localhost 3000 --manual

# Try the built-in demo server
npm run demo
```

Environment variables: `P2P_LOCALHOST_VIEWER`, `P2P_LOCALHOST_TURN_URL`, `P2P_LOCALHOST_TURN_USER`, `P2P_LOCALHOST_TURN_PASS`.

## Programmatic API

```js
import { startHost, cleanupWebRtc } from 'p2p-localhost';

const host = await startHost({
  targetHost: '127.0.0.1',
  targetPort: 3000,
});

console.log(host.buildShareUrl('https://my-p2p-viewer.pages.dev/'));

// On shutdown:
host.close();
cleanupWebRtc();
```

## Agent Skill & LLM Docs

Install the bundled [SKILL.md](./SKILL.md) for Claude Code, Cursor, Codex, and other agent tools:

```bash
npx skills add cristicretu/p2p-localhost
```

Machine-readable reference for agents: [llms.txt](./llms.txt).

## Measured performance

Measured on macOS arm64 (Apple M4 Max), Node v24.9.0, headless Chromium (`playwright-core`) against a separate-origin demo server (interleaved A/B `N=5` pairs, SHA-256 verified on every 10 MiB download and 1 MiB upload, `0` direct browser hits to the target port):

| Metric | Initial (`4dc576f`) | Optimized (dual-DC + `RES_FULL`/`REQ_FULL` + 512 KiB SCTP pacing) |
| --- | --- | --- |
| Mixed-load API p95 (during 10 MiB download) | 121.8 ms | **31.0 ms (3.93x faster)** |
| HTTP POST RTT p95 | 2.30 ms | **2.10 ms** |
| 30 parallel assets | 13.5 ms p50 (14.0 ms p95) | **13.0 ms p50 (13.4 ms p95)** |
| 10 MiB binary download (SHA-256 exact) | 44.6 MB/s p50 | **44.4 MB/s p50** (90% of 49.7 MB/s raw Chrome `dcsctp` ceiling) |
| 1 MiB PUT upload (SHA-256 exact) | 23.0 MB/s p50 | **22.9 MB/s p50** |
| Signaling bytes (encrypted SDP only) | ~4 KB | ~4 KB |
| HTTP payload bytes via any relay server | 0 B | 0 B |

Raw Chromium `dcsctp` <-> `libdatachannel` DTLS+SCTP loopback ceiling measured 49.7 MB/s (1 PC, 128 KiB) to 52.9 MB/s (2 PCs), capped by single-process `usrsctp` + DTLS overhead.

## Tests & benchmarks

```bash
npm test       # Unit tests + real Chromium E2E (local signal, multi-peer + 502, manual zero-relay, public MQTT-WSS)
npm run bench  # End-to-end latency, mixed-load fairness, and 10 MiB throughput benchmark
```

## Known limitations

- **Symmetric NAT / strict corporate firewalls**: Without a TURN relay, direct WebRTC ICE fails when both peers sit behind symmetric NATs or UDP-blocking firewalls. Pass `--turn` with your own TURN credentials for automatic fallback.
- **Browser-only (not for raw `curl` / webhook receivers)**: Because the reverse proxy runs in a browser Service Worker, non-browser HTTP clients cannot open the share URL.
- **HTTPS requirement for Service Workers**: Browsers only allow Service Workers on `https://` origins (plus `http://localhost` / `http://127.0.0.1`). Remote sharing requires hosting the static `viewer/` folder on a root-scope HTTPS static host.
- **Cookies**: Sign-ins work, including `HttpOnly` cookies. A Service Worker can't read or set those, so the host keeps them in memory, separately for every guest, until you stop it. `document.cookie` and `localStorage` live in the guest's browser under the viewer's address, so links opened in the same browser share them, as ports on `localhost` do. A viewer from before 0.1.2 also gets signed in, but a reload signs it out: upload the `viewer/` folder again.
- **WebSockets & HMR**: Same-origin WebSockets work through the injected `/_p2p/ws-shim.js` script on HTML documents (including Vite/Next dev sockets targeting `location.host`). Apps that hardcode `ws://localhost:<port>` or enforce strict CSP blocking `script-src 'self'` will bypass or block the shim.
- **Iframe embedding**: The proxied app renders inside a full-bleed same-origin `<iframe>` so the parent window keeps the `RTCPeerConnection` alive across full page navigations. The host strips `X-Frame-Options` and CSP `frame-ancestors`; apps that explicitly break out via `window.top.location` reload the shell.

## Curly Stack

p2p-localhost is one of the five small dev tools in [Curly Stack](https://stack.cretu.dev). These are the others:

<a href="https://github.com/cristicretu/wt-host"><img src="https://raw.githubusercontent.com/cristicretu/wt-host/main/.github/figure.webp" alt="wt-host" width="150"></a>
<a href="https://github.com/cristicretu/gh-mount"><img src="https://raw.githubusercontent.com/cristicretu/gh-mount/main/.github/figure.webp" alt="gh-mount" width="150"></a>
<a href="https://github.com/cristicretu/npm-mount"><img src="https://raw.githubusercontent.com/cristicretu/npm-mount/main/.github/figure.webp" alt="npm-mount" width="150"></a>
<a href="https://github.com/cristicretu/tab-fs"><img src="https://raw.githubusercontent.com/cristicretu/tab-fs/main/.github/figure.webp" alt="tab-fs" width="150"></a>

To install all five:

```bash
curl -fsSL https://stack.cretu.dev/install.sh | sh
```
