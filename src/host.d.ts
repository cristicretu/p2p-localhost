export interface TurnConfig {
  urls: string | string[];
  username?: string;
  credential?: string;
}

export interface PeerConnectInfo {
  chunkSize: number;
  candidatePair?: {
    local?: { address: string; port: number; type: string };
    remote?: { address: string; port: number; type: string };
  } | null;
}

export interface HostStats {
  activePeers: number;
  requests: number;
  bytesIn: number;
  bytesOut: number;
}

export interface StartHostOptions {
  targetHost?: string;
  targetPort: number;
  room?: string;
  key?: string;
  signalUrl?: string | null;
  iceServers?: string[];
  turn?: TurnConfig | null;
  chunkSizeCap?: number;
  onLog?: ((line: string) => void) | null;
  onPeerConnect?: (peerId: string, info: PeerConnectInfo) => void;
  onPeerDisconnect?: (peerId: string) => void;
}

export interface RunningHost {
  room: string;
  key: string;
  transport: string;
  getStats(): HostStats;
  buildShareUrl(viewerBaseUrl: string): string;
  close(): void;
}

export interface StartManualHostOptions {
  targetHost?: string;
  targetPort: number;
  iceServers?: string[];
  chunkSizeCap?: number;
  gatherTimeoutMs?: number;
  onLog?: ((line: string) => void) | null;
  onPeerConnect?: (peerId: string, info: PeerConnectInfo) => void;
  onPeerDisconnect?: (peerId: string) => void;
}

export interface RunningManualHost {
  offerCode: string;
  buildShareUrl(viewerBaseUrl: string): string;
  acceptAnswer(answerCode: string): Promise<unknown>;
  getStats(): HostStats;
  close(): void;
}

export function startHost(options: StartHostOptions): Promise<RunningHost>;
export function startManualHost(options: StartManualHostOptions): Promise<RunningManualHost>;
export function cleanupWebRtc(): void;
export function rewriteLocationHeader(location: string, targetHost: string, targetPort: number | string): string;
export function sanitizeCspForIframe(csp: string): string;
