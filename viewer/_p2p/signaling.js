/**
 * Multi-transport, end-to-end encrypted WebRTC signaling client.
 * Zero Node-only dependencies — works identically in Node 22+ and browsers.
 *
 * Supported transports:
 *  1. Public MQTT-over-WSS multi-broker racing (default; zero custom server)
 *  2. Optional WebSocket relay URL (ws:// or wss://) for local/private networks
 *
 * Every signaling payload (SDP offer/answer and ICE candidates) is encrypted
 * with AES-256-GCM using the 256-bit key in the URL fragment (#k=...).
 */

import {
  importAesKey,
  deriveTopicId,
  encryptJson,
  decryptJson,
  randomToken,
} from './crypto.js';
import {
  connectMqttWs,
  DEFAULT_PUBLIC_MQTT_BROKERS,
} from './mqtt-ws.js';

/**
 * Connect to an encrypted signaling channel.
 *
 * @param {object} opts
 * @param {string} opts.room
 * @param {string} opts.keyBase64Url
 * @param {string} opts.subscribeChannel - e.g. 'host' or 'peer/<id>'
 * @param {(msg: any) => void} opts.onMessage
 * @param {string} [opts.signalUrl] - optional ws:// or wss:// URL; if omitted uses public MQTT brokers
 * @param {string[]} [opts.mqttBrokers]
 * @param {number} [opts.timeoutMs]
 */
export async function connectSignaling({
  room,
  keyBase64Url,
  subscribeChannel,
  onMessage,
  onBrokerReady = null,
  autoReconnect = false,
  signalUrl = null,
  mqttBrokers = DEFAULT_PUBLIC_MQTT_BROKERS,
  timeoutMs = 8000,
}) {
  const aesKey = await importAesKey(keyBase64Url);
  const topicId = await deriveTopicId(room, keyBase64Url);
  const prefix = `p2plh/v1/${topicId}`;
  const subTopic = `${prefix}/${subscribeChannel}`;

  const seenIds = new Set();
  const handleEncrypted = async (rawPayload) => {
    try {
      const decrypted = await decryptJson(aesKey, rawPayload);
      if (!decrypted || typeof decrypted !== 'object') return;
      if (decrypted._mid) {
        if (seenIds.has(decrypted._mid)) return;
        seenIds.add(decrypted._mid);
        if (seenIds.size > 2000) {
          const first = seenIds.values().next().value;
          seenIds.delete(first);
        }
      }
      onMessage?.(decrypted);
    } catch {
      // Ignore messages not encrypted with our room key or malformed payloads.
    }
  };

  if (signalUrl && /^wss?:\/\//i.test(signalUrl) && !signalUrl.includes('/mqtt')) {
    return connectPlainWsSignaling({
      signalUrl,
      prefix,
      subTopic,
      aesKey,
      handleEncrypted,
      timeoutMs,
    });
  }

  const brokers = signalUrl ? [signalUrl] : mqttBrokers;
  return connectMqttRaceSignaling({
    brokers,
    prefix,
    subTopic,
    aesKey,
    handleEncrypted,
    onBrokerReady,
    autoReconnect,
    timeoutMs,
  });
}

async function connectPlainWsSignaling({
  signalUrl,
  prefix,
  subTopic,
  aesKey,
  handleEncrypted,
  timeoutMs,
}) {
  return new Promise((resolve, reject) => {
    let settled = false;
    let closed = false;
    const ws = new WebSocket(signalUrl);

    const timer = setTimeout(() => {
      if (!settled) {
        settled = true;
        try { ws.close(); } catch {}
        reject(new Error(`Signaling WS timeout: ${signalUrl}`));
      }
    }, timeoutMs);

    ws.onopen = () => {
      ws.send(JSON.stringify({ op: 'sub', topic: subTopic }));
      if (!settled) {
        settled = true;
        clearTimeout(timer);
        resolve({
          transport: `ws:${signalUrl}`,
          async send(targetChannel, msgObj) {
            if (closed || ws.readyState !== 1) return false;
            const envelope = { ...msgObj, _mid: randomToken(8) };
            const payload = await encryptJson(aesKey, envelope);
            ws.send(JSON.stringify({ op: 'pub', topic: `${prefix}/${targetChannel}`, payload }));
            return true;
          },
          close() {
            if (closed) return;
            closed = true;
            try { ws.close(); } catch {}
          },
        });
      }
    };

    ws.onmessage = (ev) => {
      try {
        const parsed = JSON.parse(typeof ev.data === 'string' ? ev.data : '');
        if (parsed.op === 'msg' && typeof parsed.payload === 'string') {
          handleEncrypted(parsed.payload);
        }
      } catch {}
    };

    ws.onerror = () => {
      if (!settled) {
        settled = true;
        clearTimeout(timer);
        reject(new Error(`Signaling WS error: ${signalUrl}`));
      }
    };

    ws.onclose = () => {
      closed = true;
      if (!settled) {
        settled = true;
        clearTimeout(timer);
        reject(new Error(`Signaling WS closed before ready: ${signalUrl}`));
      }
    };
  });
}

async function connectMqttRaceSignaling({
  brokers,
  prefix,
  subTopic,
  aesKey,
  handleEncrypted,
  onBrokerReady,
  autoReconnect,
  timeoutMs,
}) {
  const activeClients = [];
  const allClients = new Set();
  let closed = false;

  const attempts = brokers.map((url) =>
    connectMqttWs(url, subTopic, {
      timeoutMs,
      autoReconnect,
      onSocket(client) {
        allClients.add(client);
        if (closed) client.close();
      },
      onMessage(_topic, message) {
        handleEncrypted(message);
      },
    }).then((client) => {
      if (closed) {
        client.close();
        return null;
      }
      activeClients.push(client);
      onBrokerReady?.(client.url);
      return client;
    })
  );

  // Resolve as soon as the first broker connects; keep secondary brokers as live fallback.
  const firstClient = await Promise.any(attempts);
  // Prevent unhandled rejections from slower/failing secondary brokers.
  for (const p of attempts) {
    p.catch(() => {});
  }

  return {
    transport: `mqtt:${firstClient.url}`,
    activeBrokers: () => activeClients.filter((c) => c.isConnected()).map((c) => c.url),
    async send(targetChannel, msgObj) {
      if (closed) return false;
      const envelope = { ...msgObj, _mid: randomToken(8) };
      const payload = await encryptJson(aesKey, envelope);
      const targetTopic = `${prefix}/${targetChannel}`;
      let sent = 0;
      for (const c of activeClients) {
        if (c.publish(targetTopic, payload)) sent++;
      }
      return sent > 0;
    },
    close() {
      if (closed) return;
      closed = true;
      for (const c of allClients) c.close();
      allClients.clear();
      activeClients.length = 0;
    },
  };
}
