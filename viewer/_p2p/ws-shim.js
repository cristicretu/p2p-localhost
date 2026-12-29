/**
 * Same-origin WebSocket shim injected into proxied HTML documents.
 *
 * Service Workers cannot intercept `new WebSocket(...)` directly. This shim
 * redirects same-origin WebSocket connections through the parent shell window's
 * WebRTC DataChannel (WS_OPEN / WS_MSG / WS_CLOSE), while leaving external
 * WebSockets untouched.
 */
(() => {
  if (window.__p2pWsShimInstalled) return;
  window.__p2pWsShimInstalled = true;

  const linkId = () => {
    let shell = window;
    while (!shell.__p2p && shell !== shell.parent) shell = shell.parent;
    return shell.__p2p?.id;
  };

  // When the browser restarts sw.js it forgets which link each page belongs to, and asks
  navigator.serviceWorker?.addEventListener('message', (ev) => {
    if (ev.data?.type !== 'REQUEST_BRIDGE_PORT') return;
    const link = linkId();
    if (link) ev.source.postMessage({ type: 'PAGE_OF', link });
  });

  // Safari and Firefox don't tell sw.js which page a navigation comes from, so it hears it from us
  const leavingFor = (url) => {
    const to = url && new URL(url, document.baseURI);
    if (to && to.origin !== window.location.origin) return;
    navigator.serviceWorker?.controller?.postMessage({ type: 'LEAVING', link: linkId(), to: to?.pathname });
  };
  const attempt = (find) => (ev) => {
    try {
      const url = find(ev);
      if (url) leavingFor(url);
    } catch {}
  };
  window.addEventListener('click', attempt((ev) => ev.target.closest?.('a[href], area[href]')?.href), true);
  window.addEventListener('submit', attempt((ev) => ev.submitter?.formAction || ev.target.getAttribute('action') || window.location.href), true);
  if (window.navigation) {
    window.navigation.addEventListener('navigate', attempt((ev) => !ev.hashChange && ev.destination.url));
  } else {
    window.addEventListener('beforeunload', () => leavingFor(null));
  }

  if (window.parent === window) return;

  const NativeWebSocket = window.WebSocket;

  class P2PWebSocket extends EventTarget {
    static CONNECTING = 0;
    static OPEN = 1;
    static CLOSING = 2;
    static CLOSED = 3;

    constructor(url, protocols) {
      let resolved;
      try {
        resolved = new URL(String(url), window.location.href);
      } catch {
        return new NativeWebSocket(url, protocols);
      }

      const isSameOrigin =
        (resolved.protocol === 'ws:' || resolved.protocol === 'wss:') &&
        resolved.host === window.location.host;

      if (!isSameOrigin) {
        return protocols !== undefined
          ? new NativeWebSocket(url, protocols)
          : new NativeWebSocket(url);
      }

      super();
      this.CONNECTING = 0;
      this.OPEN = 1;
      this.CLOSING = 2;
      this.CLOSED = 3;
      this.url = resolved.href;
      this.readyState = 0;
      this.bufferedAmount = 0;
      this.extensions = '';
      this.protocol = '';
      this.binaryType = 'blob';
      this.onopen = null;
      this.onmessage = null;
      this.onerror = null;
      this.onclose = null;

      const protoList = Array.isArray(protocols)
        ? protocols
        : typeof protocols === 'string'
          ? [protocols]
          : [];

      const mc = new MessageChannel();
      this._port = mc.port1;
      this._port.onmessage = (ev) => this._handleMessage(ev.data);

      window.parent.postMessage(
        {
          type: '__p2p_ws_open',
          path: resolved.pathname + resolved.search,
          protocols: protoList,
          cookies: document.cookie,
        },
        window.location.origin,
        [mc.port2]
      );
    }

    _emit(type, ev) {
      const handler = this[`on${type}`];
      if (typeof handler === 'function') {
        try {
          handler.call(this, ev);
        } catch (err) {
          setTimeout(() => { throw err; }, 0);
        }
      }
      this.dispatchEvent(ev);
    }

    _handleMessage(msg) {
      if (!msg || typeof msg !== 'object') return;
      if (msg.type === 'open') {
        if (this.readyState !== 0) return;
        this.readyState = 1;
        this.protocol = msg.protocol || '';
        this._emit('open', new Event('open'));
      } else if (msg.type === 'message') {
        if (this.readyState !== 1) return;
        let data = msg.data;
        if (msg.binary && data instanceof ArrayBuffer && this.binaryType === 'blob') {
          data = new Blob([data]);
        }
        this._emit('message', new MessageEvent('message', { data, origin: window.location.origin }));
      } else if (msg.type === 'close') {
        if (this.readyState === 3) return;
        this.readyState = 3;
        this._port?.close();
        this._emit(
          'close',
          new CloseEvent('close', {
            code: msg.code || 1000,
            reason: msg.reason || '',
            wasClean: msg.code === 1000,
          })
        );
      } else if (msg.type === 'error') {
        this._emit('error', new Event('error'));
      }
    }

    send(data) {
      if (this.readyState !== 1) {
        throw new DOMException('WebSocket is not open', 'InvalidStateError');
      }
      if (typeof data === 'string') {
        this._port.postMessage({ type: 'send', binary: false, data });
      } else if (data instanceof ArrayBuffer) {
        const copy = data.slice(0);
        this._port.postMessage({ type: 'send', binary: true, data: copy }, [copy]);
      } else if (ArrayBuffer.isView(data)) {
        const copy = data.buffer.slice(data.byteOffset, data.byteOffset + data.byteLength);
        this._port.postMessage({ type: 'send', binary: true, data: copy }, [copy]);
      } else if (data instanceof Blob) {
        data.arrayBuffer().then((ab) => {
          if (this.readyState === 1) {
            this._port.postMessage({ type: 'send', binary: true, data: ab }, [ab]);
          }
        });
      } else {
        this._port.postMessage({ type: 'send', binary: false, data: String(data) });
      }
    }

    close(code = 1000, reason = '') {
      if (this.readyState === 2 || this.readyState === 3) return;
      this.readyState = 2;
      this._port.postMessage({ type: 'close', code, reason });
    }
  }

  window.WebSocket = P2PWebSocket;
})();
