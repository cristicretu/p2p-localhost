---
name: p2p-localhost
description: Share any local dev server (localhost:<port>) over direct peer-to-peer WebRTC DataChannels and a browser Service Worker reverse proxy with zero tunnel server.
---

# p2p-localhost Agent Skill

Use `p2p-localhost` whenever you need to share a local HTTP or WebSocket dev server (`localhost:3000`, Vite, Next.js, Express, API, SSE, binary downloads) with another browser or phone without a central tunnel relay server, account, or bandwidth cap.

## Quick Start

```bash
# Local test (serves static viewer on http://localhost:4173)
npx p2p-localhost 3000

# Share remotely using your own root-scope HTTPS static viewer
npx p2p-localhost 3000 --viewer https://my-p2p-viewer.pages.dev/

# Or set once in shell profile
export P2P_LOCALHOST_VIEWER=https://my-p2p-viewer.pages.dev/
npx p2p-localhost 3000

# 100% offline / airgapped LAN copy-paste SDP mode (zero external servers or STUN)
npx p2p-localhost 3000 --manual
```

## Deploy Your Own Static Viewer (One-Time, $0)

`viewer/` is ~20 KB of static HTML and ES modules with zero backend routes. Host it on a **root-scope** HTTPS origin (do not deploy under a subpath such as `user.github.io/repo/` — browsers cap Service Worker scope to the subpath):

```bash
# Cloudflare Pages (free, unlimited static bandwidth)
npx wrangler pages deploy viewer --project-name my-p2p-viewer

# Or Vercel
npx vercel viewer --prod

# Or Netlify
npx netlify deploy --dir=viewer --prod
```

## Symmetric NAT Fallback (`--turn`)

Direct P2P works across most home/mobile NATs via STUN. For symmetric NATs or strict corporate firewalls, supply your own TURN relay (WebRTC DTLS still end-to-end encrypts 100% of HTTP bytes):

```bash
npx p2p-localhost 3000 \
  --viewer https://my-p2p-viewer.pages.dev/ \
  --turn turn:turn.example.com:3478 \
  --turn-user <user> \
  --turn-pass <pass>
```

Environment variables: `P2P_LOCALHOST_VIEWER`, `P2P_LOCALHOST_TURN_URL`, `P2P_LOCALHOST_TURN_USER`, `P2P_LOCALHOST_TURN_PASS`.

## Programmatic Node API

```js
import { startHost, cleanupWebRtc } from 'p2p-localhost';

const host = await startHost({
  targetHost: '127.0.0.1',
  targetPort: 3000,
});

console.log(host.buildShareUrl('https://my-p2p-viewer.pages.dev/'));
// Later:
host.close();
cleanupWebRtc();
```

## Constraints to Keep in Mind

- **Node 22+** is required (uses built-in `WebSocket`, `crypto.subtle`, and `CompressionStream`).
- **HTTPS required for remote Service Workers**: remote viewers must load `viewer/` from an `https://` root origin (`http://localhost` works locally).
- **Cookies**: Sign-ins work, including `HttpOnly` cookies: the host keeps them in memory, separately for every guest, until it stops. A self-hosted `viewer/` from before 0.1.2 needs to be uploaded again for sign-ins to last through a reload.
- **WebSockets**: Same-origin `ws://`/`wss://` URLs targeting `location.host` are tunneled automatically via `/_p2p/ws-shim.js`.
