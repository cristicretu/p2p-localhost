export const HEADER_SIZE: number;
export const DEFAULT_CHUNK_SIZE: number;
export const MAX_CHUNK_SIZE: number;

export const FrameType: Readonly<{
  REQ_HEAD: 0x01;
  REQ_BODY: 0x02;
  REQ_ABORT: 0x03;
  REQ_FULL: 0x04;
  RES_HEAD: 0x11;
  RES_BODY: 0x12;
  RES_ERROR: 0x13;
  RES_FULL: 0x14;
  WS_OPEN: 0x20;
  WS_OPENED: 0x21;
  WS_MSG: 0x22;
  WS_CLOSE: 0x23;
  PING: 0x30;
  PONG: 0x31;
  HELLO: 0x32;
  SET_COOKIES: 0x33;
}>;

export const Flags: Readonly<{
  NONE: 0x00;
  FIN: 0x01;
  BINARY: 0x02;
}>;

export interface DecodedFrame {
  type: number;
  flags: number;
  meta: number;
  streamId: number;
  payload: Uint8Array;
}

export function encodeFrame(
  type: number,
  streamId: number,
  payload?: Uint8Array | null,
  flags?: number,
  meta?: number
): Uint8Array;

export function encodeJsonFrame(
  type: number,
  streamId: number,
  obj: unknown,
  flags?: number,
  meta?: number
): Uint8Array;

export function encodeFullFrame(
  type: number,
  streamId: number,
  headObj: unknown,
  bodyBytes?: Uint8Array | null,
  flags?: number
): Uint8Array;

export function decodeFrame(raw: Uint8Array | ArrayBuffer): DecodedFrame;
export function decodeJsonPayload(payload: Uint8Array): any;
export function decodeFullPayload(payload: Uint8Array): { head: any; body: Uint8Array };
export function encodePingPayload(tsMs: number): Uint8Array;
export function decodePingPayload(payload: Uint8Array): number;
export function computeChunkSize(maxMessageSize: number, cap?: number): number;

export const HOP_BY_HOP_HEADERS: Set<string>;
export const NULL_BODY_STATUSES: Set<number>;
