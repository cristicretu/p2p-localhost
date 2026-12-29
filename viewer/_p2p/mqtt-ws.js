/**
 * Minimal zero-dependency MQTT v3.1.1 over WebSocket client (QoS 0).
 * Works identically in Node 22+ and modern browsers using the standard WebSocket API.
 *
 * Used strictly as an oblivious pub/sub rendezvous for E2E-encrypted WebRTC SDP messages.
 * Zero HTTP bytes ever pass through MQTT.
 */

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

function encodeRemainingLength(len) {
  const out = [];
  let x = len;
  do {
    let digit = x % 128;
    x = Math.floor(x / 128);
    if (x > 0) digit |= 0x80;
    out.push(digit);
  } while (x > 0);
  return out;
}

function encodeUtf8String(str) {
  const bytes = textEncoder.encode(str);
  const out = new Uint8Array(2 + bytes.length);
  out[0] = (bytes.length >> 8) & 0xff;
  out[1] = bytes.length & 0xff;
  out.set(bytes, 2);
  return out;
}

function concatBytes(parts) {
  let total = 0;
  for (const p of parts) total += p.length;
  const out = new Uint8Array(total);
  let offset = 0;
  for (const p of parts) {
    out.set(p, offset);
    offset += p.length;
  }
  return out;
}

export function buildConnectPacket(clientId, keepAliveSec = 30) {
  const varHeader = new Uint8Array([
    0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, // "MQTT"
    0x04, // protocol level 4 (3.1.1)
    0x02, // clean session
    (keepAliveSec >> 8) & 0xff,
    keepAliveSec & 0xff,
  ]);
  const payload = encodeUtf8String(clientId);
  const remLen = encodeRemainingLength(varHeader.length + payload.length);
  return concatBytes([new Uint8Array([0x10, ...remLen]), varHeader, payload]);
}

export function buildSubscribePacket(packetId, topic) {
  const varHeader = new Uint8Array([(packetId >> 8) & 0xff, packetId & 0xff]);
  const topicBytes = encodeUtf8String(topic);
  const qos = new Uint8Array([0x00]);
  const remLen = encodeRemainingLength(varHeader.length + topicBytes.length + qos.length);
  return concatBytes([new Uint8Array([0x82, ...remLen]), varHeader, topicBytes, qos]);
}

export function buildPublishPacket(topic, messageStr) {
  const topicBytes = encodeUtf8String(topic);
  const payload = textEncoder.encode(messageStr);
  const remLen = encodeRemainingLength(topicBytes.length + payload.length);
  return concatBytes([new Uint8Array([0x30, ...remLen]), topicBytes, payload]);
}

export function buildPingReqPacket() {
  return new Uint8Array([0xc0, 0x00]);
}

export function buildDisconnectPacket() {
  return new Uint8Array([0xe0, 0x00]);
}

/**
 * Parse one or more MQTT packets from a Uint8Array stream buffer.
 * Returns { packets, remaining }.
 */
export function parseMqttPackets(buf) {
  const packets = [];
  let offset = 0;

  while (offset + 2 <= buf.length) {
    const header = buf[offset];
    const packetType = header >> 4;
    const flags = header & 0x0f;

    let multiplier = 1;
    let remLen = 0;
    let pos = offset + 1;
    let completeLen = false;

    while (pos < buf.length && pos <= offset + 4) {
      const byte = buf[pos++];
      remLen += (byte & 0x7f) * multiplier;
      multiplier *= 128;
      if ((byte & 0x80) === 0) {
        completeLen = true;
        break;
      }
    }

    if (!completeLen) break;
    const packetEnd = pos + remLen;
    if (packetEnd > buf.length) break;

    const body = buf.subarray(pos, packetEnd);
    if (packetType === 3) {
      // PUBLISH
      const topicLen = (body[0] << 8) | body[1];
      const topic = textDecoder.decode(body.subarray(2, 2 + topicLen));
      const qos = (flags >> 1) & 0x03;
      const payloadStart = 2 + topicLen + (qos > 0 ? 2 : 0);
      const message = textDecoder.decode(body.subarray(payloadStart));
      packets.push({ type: 'publish', topic, message });
    } else if (packetType === 2) {
      // CONNACK
      packets.push({ type: 'connack', returnCode: body[1] ?? 0 });
    } else if (packetType === 9) {
      packets.push({ type: 'suback' });
    } else if (packetType === 13) {
      packets.push({ type: 'pingresp' });
    }

    offset = packetEnd;
  }

  return {
    packets,
    remaining: offset < buf.length ? buf.slice(offset) : new Uint8Array(0),
  };
}

export const DEFAULT_PUBLIC_MQTT_BROKERS = [
  'wss://broker.hivemq.com:8884/mqtt',
  'wss://broker.emqx.io:8084/mqtt',
  'wss://test.mosquitto.org:8081/mqtt',
];

/**
 * Connect to a single MQTT-over-WSS broker, subscribe to a topic, and expose publish/close.
 * Optionally auto-reconnects on unexpected drop (for long-lived host listeners).
 */
export function connectMqttWs(
  brokerUrl,
  topic,
  { onMessage, onError, onReconnect, onSocket, autoReconnect = false, timeoutMs = 6000 } = {}
) {
  return new Promise((resolve, reject) => {
    let settled = false;
    let closed = false;
    let ws = null;
    let pingTimer = null;
    let reconnectTimer = null;
    let reconnectDelay = 1000;

    const api = {
      url: brokerUrl,
      isConnected() {
        return !closed && ws && ws.readyState === 1;
      },
      publish(targetTopic, messageStr) {
        if (closed || !ws || ws.readyState !== 1) return false;
        ws.send(buildPublishPacket(targetTopic, messageStr));
        return true;
      },
      close() {
        if (closed) return;
        closed = true;
        if (pingTimer) clearInterval(pingTimer);
        if (reconnectTimer) clearTimeout(reconnectTimer);
        try {
          if (ws && ws.readyState === 1) ws.send(buildDisconnectPacket());
          ws?.close();
        } catch {}
      },
    };

    function openSocket(isInitial) {
      if (closed) return;
      let rxBuf = new Uint8Array(0);
      const clientId = `p2plh_${Math.random().toString(36).slice(2, 12)}`;
      ws = new WebSocket(brokerUrl, 'mqtt');
      ws.binaryType = 'arraybuffer';
      onSocket?.(api);

      const timer = isInitial
        ? setTimeout(() => {
            if (!settled) {
              settled = true;
              try { ws.close(); } catch {}
              reject(new Error(`MQTT connect timeout: ${brokerUrl}`));
            }
          }, timeoutMs)
        : null;
      if (timer?.unref) timer.unref();

      ws.onopen = () => {
        if (closed || !ws || ws.readyState !== 1) {
          try { ws?.close(); } catch {}
          return;
        }
        try {
          ws.send(buildConnectPacket(clientId, 30));
        } catch {}
      };

      ws.onmessage = async (ev) => {
        let chunk;
        if (ev.data instanceof ArrayBuffer) {
          chunk = new Uint8Array(ev.data);
        } else if (ArrayBuffer.isView(ev.data)) {
          chunk = new Uint8Array(ev.data.buffer, ev.data.byteOffset, ev.data.byteLength);
        } else if (typeof Blob !== 'undefined' && ev.data instanceof Blob) {
          chunk = new Uint8Array(await ev.data.arrayBuffer());
        } else {
          return;
        }

        rxBuf = rxBuf.length ? concatBytes([rxBuf, chunk]) : chunk;
        const { packets, remaining } = parseMqttPackets(rxBuf);
        rxBuf = remaining;

        for (const pkt of packets) {
          if (pkt.type === 'connack') {
            if (pkt.returnCode !== 0) {
              if (!settled) {
                settled = true;
                if (timer) clearTimeout(timer);
                reject(new Error(`MQTT CONNACK error ${pkt.returnCode} on ${brokerUrl}`));
              }
              api.close();
              return;
            }
            ws.send(buildSubscribePacket(1, topic));
          } else if (pkt.type === 'suback') {
            reconnectDelay = 1000;
            if (pingTimer) clearInterval(pingTimer);
            pingTimer = setInterval(() => {
              if (!closed && ws && ws.readyState === 1) {
                ws.send(buildPingReqPacket());
              }
            }, 20000);
            if (pingTimer.unref) pingTimer.unref();

            if (!settled) {
              settled = true;
              if (timer) clearTimeout(timer);
              resolve(api);
            } else {
              onReconnect?.(api);
            }
          } else if (pkt.type === 'publish') {
            onMessage?.(pkt.topic, pkt.message);
          }
        }
      };

      ws.onerror = (err) => {
        if (!settled) {
          settled = true;
          if (timer) clearTimeout(timer);
          reject(new Error(`MQTT WS error on ${brokerUrl}`));
        } else if (!closed) {
          onError?.(err);
        }
      };

      ws.onclose = () => {
        if (timer) clearTimeout(timer);
        if (pingTimer) {
          clearInterval(pingTimer);
          pingTimer = null;
        }
        if (!settled) {
          settled = true;
          reject(new Error(`MQTT WS closed before ready: ${brokerUrl}`));
          return;
        }
        if (!closed && autoReconnect) {
          reconnectTimer = setTimeout(() => openSocket(false), reconnectDelay);
          if (reconnectTimer.unref) reconnectTimer.unref();
          reconnectDelay = Math.min(reconnectDelay * 2, 15000);
        }
      };
    }

    openSocket(true);
  });
}
