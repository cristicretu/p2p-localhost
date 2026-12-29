# p2p-localhost

Share a local dev server (`localhost:3000`) directly to another browser over a WebRTC DataChannel and a browser Service Worker. No tunnel server sees your HTTP bytes, no account, and no bandwidth cap.

## How it works

```
Browser tab (static viewer origin)
  ├── index.html + _p2p/client.js   Holds RTCPeerConnection + RTCDataChannel
  ├── sw.js                         Intercepts every same-origin fetch() as a reverse proxy
  └── <iframe src="/">              Renders the proxied app full-bleed
         │
         │  DTLS-encrypted WebRTC DataChannels (ctrl + bulk, 8-byte binary framing)
         ▼
Local CLI (Node 22+ / libdatachannel)
  └── Dual-channel scheduler (p2p-localhost ctrl + p2p-bulk) + HTTP/1.1 & WS bridge -> 127.0.0.1:<port>
```

1. The local CLI prints a share URL whose fragment (`#r=...&k=...`) holds an ephemeral room ID and 256-bit AES-GCM key. URL fragments are never sent to static hosts.
2. Host and browser exchange ~3 KB of AES-256-GCM encrypted WebRTC SDP/ICE messages via public MQTT-over-WSS relays (HiveMQ, EMQX, and Mosquitto raced in parallel) or completely offline via `--manual` copy/paste SDP. Once the DataChannel opens, signaling disconnects.
3. The viewer registers `sw.js` at scope `/`, attaches a `MessageChannel` bridge, and mounts `<iframe src="/">` full-bleed. Every `fetch` (HTML, CSS, JS, images, `POST`/`PUT`/`DELETE`, redirects, SSE `ReadableStream`, large binary files) is multiplexed over the DataChannel to `127.0.0.1:<port>` and streamed back to the browser.
4. For `text/html` documents, `sw.js` injects `/_p2p/ws-shim.js` (byte-safe splice after `<head>`) so same-origin WebSockets tunnel over the same DataChannel.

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
npx github:cristicretu/p2p-localhost 3000

# Or pass your viewer URL explicitly
npx github:cristicretu/p2p-localhost 3000 --viewer https://my-p2p-viewer.pages.dev/

# Local-only test (serves viewer/ on http://localhost:4173 if no viewer URL is set)
npx github:cristicretu/p2p-localhost 3000

# 100% offline / airgapped LAN mode (zero external signaling or STUN servers)
npx github:cristicretu/p2p-localhost 3000 --manual

# Try the built-in demo server
npm run demo
```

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
npm run bench  # End-to-end latency and 10 MiB throughput benchmark
```

## Known limitations

- **Symmetric NAT / strict corporate firewalls**: Without a TURN relay, direct WebRTC ICE fails when both peers sit behind symmetric NATs or UDP-blocking firewalls.
- **HTTPS requirement for Service Workers**: Browsers only allow Service Workers on `https://` origins (plus `http://localhost` / `http://127.0.0.1`). Remote sharing requires hosting the static `viewer/` folder on any HTTPS static host.
- **HttpOnly `Set-Cookie` headers**: Per the Fetch specification, synthetic `new Response()` objects constructed inside a Service Worker cannot set `Set-Cookie` headers (`Authorization` headers, `localStorage`, `sessionStorage`, and `document.cookie` work normally).
- **WebSockets & HMR**: Same-origin WebSockets work through the injected `/_p2p/ws-shim.js` script on HTML documents (including Vite/Next dev sockets that target the page's own origin). Apps that hardcode `ws://localhost:<port>` instead of `location.host`, or enforce strict CSP blocking `script-src 'self'` on `/_p2p/ws-shim.js`, will need the app's WS URL configured to use `location.host`.
- **Iframe embedding**: The proxied app renders inside a full-bleed same-origin `<iframe>` so the parent window can keep the `RTCPeerConnection` alive across full page navigations. The host strips `X-Frame-Options` and CSP `frame-ancestors`; apps that explicitly break out via `window.top.location` may trigger a reload of the shell.
