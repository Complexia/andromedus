// Zero-dependency RFC 6455 WebSocket server over Node's `node:http` upgrade event.
// Runs identically on Node.js 18+ and Bun with zero external dependencies.

import { createHash } from "node:crypto";
import type { IncomingMessage, Server as HttpServer } from "node:http";
import { createServer as createNetServer, type Server as NetServer, type Socket as NetSocket } from "node:net";
import type { Duplex } from "node:stream";
import { WS_SUBPROTOCOL_V1 } from "./types.js";

export const WS_MAGIC_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
export const DEFAULT_MAX_WS_FRAME_BYTES = 4 * 1024 * 1024; // 4 MiB

export const WS_READY_STATE_CONNECTING = 0;
export const WS_READY_STATE_OPEN = 1;
export const WS_READY_STATE_CLOSING = 2;
export const WS_READY_STATE_CLOSED = 3;

export type DevWebSocketReadyState = 0 | 1 | 2 | 3;

export type DevWebSocketMessageListener = (data: string | Uint8Array) => void;
export type DevWebSocketCloseListener = (code: number, reason: string) => void;
export type DevWebSocketErrorListener = (error: Error) => void;

const OPCODE_CONTINUATION = 0x0;
const OPCODE_TEXT = 0x1;
const OPCODE_BINARY = 0x2;
const OPCODE_CLOSE = 0x8;
const OPCODE_PING = 0x9;
const OPCODE_PONG = 0xa;

const HTTP_STATUS_TEXT: Record<number, string> = {
  400: "Bad Request",
  401: "Unauthorized",
  403: "Forbidden",
  404: "Not Found",
  426: "Upgrade Required",
  429: "Too Many Requests",
  500: "Internal Server Error",
  503: "Service Unavailable",
};

export function computeWebSocketAccept(key: string): string {
  return createHash("sha1")
    .update(`${key.trim()}${WS_MAGIC_GUID}`)
    .digest("base64");
}

export function parseWebSocketProtocols(header: string | string[] | undefined): string[] {
  if (!header) return [];
  const raw = Array.isArray(header) ? header.join(",") : header;
  return raw
    .split(",")
    .map((p) => p.trim())
    .filter((p) => p.length > 0);
}

/**
 * Encode a server-to-client RFC 6455 frame (unmasked).
 */
export function encodeWebSocketFrame(opcode: number, payload: Uint8Array, fin = true): Buffer {
  const len = payload.byteLength;
  let headerLen = 2;
  if (len >= 126 && len <= 0xffff) {
    headerLen = 4;
  } else if (len > 0xffff) {
    headerLen = 10;
  }

  const frame = Buffer.allocUnsafe(headerLen + len);
  frame[0] = (fin ? 0x80 : 0x00) | (opcode & 0x0f);

  if (len < 126) {
    frame[1] = len;
  } else if (len <= 0xffff) {
    frame[1] = 126;
    frame.writeUInt16BE(len, 2);
  } else {
    frame[1] = 127;
    const high = Math.floor(len / 0x1_0000_0000);
    const low = len >>> 0;
    frame.writeUInt32BE(high, 2);
    frame.writeUInt32BE(low, 6);
  }

  if (len > 0) {
    frame.set(payload, headerLen);
  }
  return frame;
}

function encodeClosePayload(code?: number, reason?: string): Buffer {
  if (code === undefined) {
    return Buffer.alloc(0);
  }
  const reasonBytes = reason ? Buffer.from(reason, "utf8") : Buffer.alloc(0);
  // RFC 6455 control frame max payload is 125 bytes -> 2 bytes code + max 123 bytes reason.
  const truncatedReason = reasonBytes.byteLength > 123 ? reasonBytes.subarray(0, 123) : reasonBytes;
  const buf = Buffer.allocUnsafe(2 + truncatedReason.byteLength);
  buf.writeUInt16BE(code, 0);
  if (truncatedReason.byteLength > 0) {
    truncatedReason.copy(buf, 2);
  }
  return buf;
}

export interface DevWebSocketOptions {
  maxFrameBytes?: number;
  protocol?: string;
  head?: Buffer;
  onMessage?: DevWebSocketMessageListener;
  onClose?: DevWebSocketCloseListener;
  onError?: DevWebSocketErrorListener;
}

export class DevWebSocket {
  readonly protocol: string;

  private readonly socket: Duplex;
  private readonly maxFrameBytes: number;
  private state: DevWebSocketReadyState = WS_READY_STATE_OPEN;
  private closeFrameSent = false;
  private closeEmitted = false;
  private closeCode = 1006;
  private closeReason = "";

  private chunks: Buffer[] = [];
  private headChunkIndex = 0;
  private headOffset = 0;
  private bufferedBytes = 0;
  private fragmentOpcode: number | null = null;
  private fragmentChunks: Buffer[] = [];
  private fragmentTotalBytes = 0;
  private started = false;

  private readonly messageListeners = new Set<DevWebSocketMessageListener>();
  private readonly closeListeners = new Set<DevWebSocketCloseListener>();
  private readonly errorListeners = new Set<DevWebSocketErrorListener>();

  constructor(socket: Duplex, options: DevWebSocketOptions = {}) {
    this.socket = socket;
    this.protocol = options.protocol ?? "";
    this.maxFrameBytes = options.maxFrameBytes ?? DEFAULT_MAX_WS_FRAME_BYTES;

    if (options.onMessage) this.messageListeners.add(options.onMessage);
    if (options.onClose) this.closeListeners.add(options.onClose);
    if (options.onError) this.errorListeners.add(options.onError);

    if (options.head && options.head.byteLength > 0) {
      const headCopy = Buffer.from(options.head);
      this.chunks.push(headCopy);
      this.bufferedBytes = headCopy.byteLength;
    }

    this.socket.on("data", (chunk: Buffer | string) => {
      const buf = typeof chunk === "string" ? Buffer.from(chunk, "utf8") : chunk;
      if (buf.byteLength === 0) return;
      this.chunks.push(buf);
      this.bufferedBytes += buf.byteLength;
      if (this.started) {
        this.drainFrames();
      }
    });

    this.socket.on("error", (err: Error) => {
      for (const listener of this.errorListeners) {
        try {
          listener(err);
        } catch {
          // Ignore listener exceptions
        }
      }
      this.finalizeClosed(1006, err.message || "socket_error");
    });

    this.socket.on("end", () => {
      this.finalizeClosed(this.closeCode, this.closeReason);
    });

    this.socket.on("close", () => {
      this.finalizeClosed(this.closeCode, this.closeReason);
    });

    // Defer initial frame draining to a microtask so callers who attach listeners
    // right after `upgradeWebSocket(...)` never miss early bytes from `head`.
    queueMicrotask(() => {
      this.started = true;
      if (this.bufferedBytes > 0 && this.state === WS_READY_STATE_OPEN) {
        this.drainFrames();
      }
    });
  }

  get readyState(): DevWebSocketReadyState {
    return this.state;
  }

  onMessage(listener: DevWebSocketMessageListener): () => void {
    this.messageListeners.add(listener);
    return () => {
      this.messageListeners.delete(listener);
    };
  }

  onClose(listener: DevWebSocketCloseListener): () => void {
    this.closeListeners.add(listener);
    return () => {
      this.closeListeners.delete(listener);
    };
  }

  onError(listener: DevWebSocketErrorListener): () => void {
    this.errorListeners.add(listener);
    return () => {
      this.errorListeners.delete(listener);
    };
  }

  send(data: string | Uint8Array): void | false {
    if (this.state !== WS_READY_STATE_OPEN) return false;
    const isText = typeof data === "string";
    if (!isText && this.socket.writableLength > 65536) return false;
    const payload = isText ? Buffer.from(data, "utf8") : Buffer.from(data.buffer, data.byteOffset, data.byteLength);
    const frame = encodeWebSocketFrame(isText ? OPCODE_TEXT : OPCODE_BINARY, payload, true);
    this.safeWrite(frame);
  }

  ping(payload?: Uint8Array): void {
    if (this.state !== WS_READY_STATE_OPEN) return;
    const data = payload ? Buffer.from(payload.buffer, payload.byteOffset, payload.byteLength) : Buffer.alloc(0);
    if (data.byteLength > 125) {
      throw new Error("WebSocket ping payload cannot exceed 125 bytes.");
    }
    this.safeWrite(encodeWebSocketFrame(OPCODE_PING, data, true));
  }

  pong(payload?: Uint8Array): void {
    if (this.state !== WS_READY_STATE_OPEN && this.state !== WS_READY_STATE_CLOSING) return;
    const data = payload ? Buffer.from(payload.buffer, payload.byteOffset, payload.byteLength) : Buffer.alloc(0);
    if (data.byteLength > 125) return;
    this.safeWrite(encodeWebSocketFrame(OPCODE_PONG, data, true));
  }

  close(code = 1000, reason = ""): void {
    if (this.state === WS_READY_STATE_CLOSED) return;
    this.closeCode = code;
    this.closeReason = reason;
    if (!this.closeFrameSent) {
      this.closeFrameSent = true;
      this.state = WS_READY_STATE_CLOSING;
      const closePayload = encodeClosePayload(code, reason);
      this.safeWrite(encodeWebSocketFrame(OPCODE_CLOSE, closePayload, true));
    }
    try {
      this.socket.end();
      const destroyTimer = setTimeout(() => {
        if (!this.socket.destroyed) this.socket.destroy();
      }, 25);
      destroyTimer.unref?.();
    } catch {
      // Ignore already ended socket
    }
    this.finalizeClosed(code, reason);
  }

  private safeWrite(frame: Buffer): void {
    if (this.socket.destroyed || !this.socket.writable) return;
    try {
      this.socket.write(frame);
    } catch {
      // Ignore write failures on closing sockets
    }
  }

  private finalizeClosed(code: number, reason: string): void {
    this.state = WS_READY_STATE_CLOSED;
    if (this.closeEmitted) return;
    this.closeEmitted = true;
    this.fragmentOpcode = null;
    this.fragmentChunks = [];
    this.fragmentTotalBytes = 0;
    this.chunks = [];
    this.headChunkIndex = 0;
    this.headOffset = 0;
    this.bufferedBytes = 0;
    for (const listener of this.closeListeners) {
      try {
        listener(code, reason);
      } catch {
        // Ignore listener exceptions
      }
    }
  }

  private failProtocol(code: number, reason: string): void {
    this.close(code, reason);
    try {
      this.socket.destroy();
    } catch {
      // Ignore
    }
  }

  private emitMessage(opcode: number, payload: Buffer): void {
    const data: string | Uint8Array =
      opcode === OPCODE_TEXT ? payload.toString("utf8") : new Uint8Array(payload.buffer, payload.byteOffset, payload.byteLength);
    for (const listener of this.messageListeners) {
      try {
        listener(data);
      } catch {
        // Ignore listener exceptions
      }
    }
  }

  private peekByte(index: number): number {
    let chunkIdx = this.headChunkIndex;
    const first = this.chunks[chunkIdx]!;
    const firstAvail = first.byteLength - this.headOffset;
    if (index < firstAvail) {
      return first[this.headOffset + index]!;
    }
    let remaining = index - firstAvail;
    chunkIdx += 1;
    while (chunkIdx < this.chunks.length) {
      const chunk = this.chunks[chunkIdx]!;
      if (remaining < chunk.byteLength) {
        return chunk[remaining]!;
      }
      remaining -= chunk.byteLength;
      chunkIdx += 1;
    }
    return 0;
  }

  private peekUInt16BE(index: number): number {
    return (this.peekByte(index) << 8) | this.peekByte(index + 1);
  }

  private peekUInt32BE(index: number): number {
    return (
      ((this.peekByte(index) << 24) >>> 0) |
      (this.peekByte(index + 1) << 16) |
      (this.peekByte(index + 2) << 8) |
      this.peekByte(index + 3)
    );
  }

  private consumeBytes(count: number): void {
    let remaining = count;
    this.bufferedBytes -= count;
    if (this.bufferedBytes <= 0) {
      this.chunks = [];
      this.headChunkIndex = 0;
      this.headOffset = 0;
      this.bufferedBytes = 0;
      return;
    }
    while (remaining > 0 && this.headChunkIndex < this.chunks.length) {
      const chunk = this.chunks[this.headChunkIndex]!;
      const avail = chunk.byteLength - this.headOffset;
      if (remaining < avail) {
        this.headOffset += remaining;
        remaining = 0;
      } else {
        remaining -= avail;
        this.headChunkIndex += 1;
        this.headOffset = 0;
      }
    }
    if (this.headChunkIndex >= 32 && this.headChunkIndex * 2 >= this.chunks.length) {
      this.chunks = this.chunks.slice(this.headChunkIndex);
      this.headChunkIndex = 0;
    }
  }

  private extractUnmaskedPayload(
    headerLen: number,
    mask0: number,
    mask1: number,
    mask2: number,
    mask3: number,
    payloadLen: number,
  ): Buffer {
    this.consumeBytes(headerLen);
    if (payloadLen === 0) {
      return Buffer.alloc(0);
    }
    const payload = Buffer.allocUnsafe(payloadLen);
    let outIdx = 0;
    while (outIdx < payloadLen) {
      const chunk = this.chunks[this.headChunkIndex]!;
      const avail = chunk.byteLength - this.headOffset;
      const toCopy = Math.min(avail, payloadLen - outIdx);
      const srcBase = this.headOffset;
      for (let i = 0; i < toCopy; i += 1) {
        const k = (outIdx + i) & 3;
        const maskByte = k === 0 ? mask0 : k === 1 ? mask1 : k === 2 ? mask2 : mask3;
        payload[outIdx + i] = chunk[srcBase + i]! ^ maskByte;
      }
      outIdx += toCopy;
      this.bufferedBytes -= toCopy;
      if (toCopy === avail) {
        this.headChunkIndex += 1;
        this.headOffset = 0;
      } else {
        this.headOffset += toCopy;
      }
    }
    if (this.bufferedBytes <= 0) {
      this.chunks = [];
      this.headChunkIndex = 0;
      this.headOffset = 0;
      this.bufferedBytes = 0;
    } else if (this.headChunkIndex >= 32 && this.headChunkIndex * 2 >= this.chunks.length) {
      this.chunks = this.chunks.slice(this.headChunkIndex);
      this.headChunkIndex = 0;
    }
    return payload;
  }

  private drainFrames(): void {
    while (this.state === WS_READY_STATE_OPEN && this.bufferedBytes >= 2) {
      const b0 = this.peekByte(0);
      const b1 = this.peekByte(1);

      const fin = (b0 & 0x80) !== 0;
      const rsv = b0 & 0x70;
      const opcode = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      let payloadLen = b1 & 0x7f;

      if (rsv !== 0) {
        this.failProtocol(1002, "reserved_bits_set");
        return;
      }

      if (!masked) {
        this.failProtocol(1002, "unmasked_client_frame");
        return;
      }

      const isControl = opcode >= 0x8;
      if (isControl && (!fin || payloadLen > 125)) {
        this.failProtocol(1002, "invalid_control_frame");
        return;
      }

      let offset = 2;
      if (payloadLen === 126) {
        if (this.bufferedBytes < 4) return;
        payloadLen = this.peekUInt16BE(2);
        offset = 4;
      } else if (payloadLen === 127) {
        if (this.bufferedBytes < 10) return;
        const high = this.peekUInt32BE(2);
        const low = this.peekUInt32BE(6);
        if (high > 0x1fffff) {
          this.failProtocol(1009, "message_too_big");
          return;
        }
        payloadLen = high * 0x1_0000_0000 + low;
        offset = 10;
      }

      if (payloadLen > this.maxFrameBytes) {
        this.failProtocol(1009, "message_too_big");
        return;
      }

      const totalFrameLen = offset + 4 + payloadLen;
      if (this.bufferedBytes < totalFrameLen) {
        return;
      }

      const mask0 = this.peekByte(offset);
      const mask1 = this.peekByte(offset + 1);
      const mask2 = this.peekByte(offset + 2);
      const mask3 = this.peekByte(offset + 3);
      const payload = this.extractUnmaskedPayload(offset + 4, mask0, mask1, mask2, mask3, payloadLen);

      // Handle control frames (allowed even between fragmented data frames per RFC 6455 §5.4)
      if (opcode === OPCODE_PING) {
        this.pong(payload);
        continue;
      }
      if (opcode === OPCODE_PONG) {
        continue;
      }
      if (opcode === OPCODE_CLOSE) {
        let code = 1005;
        let reason = "";
        if (payload.byteLength === 1) {
          this.failProtocol(1002, "invalid_close_payload");
          return;
        }
        if (payload.byteLength >= 2) {
          code = payload.readUInt16BE(0);
          reason = payload.subarray(2).toString("utf8");
        }
        this.closeCode = code;
        this.closeReason = reason;
        if (!this.closeFrameSent) {
          this.closeFrameSent = true;
          this.state = WS_READY_STATE_CLOSING;
          const replyPayload = payload.byteLength >= 2 ? encodeClosePayload(code, reason) : Buffer.alloc(0);
          this.safeWrite(encodeWebSocketFrame(OPCODE_CLOSE, replyPayload, true));
        }
        try {
          this.socket.end();
          const destroyTimer = setTimeout(() => {
            if (!this.socket.destroyed) this.socket.destroy();
          }, 25);
          destroyTimer.unref?.();
        } catch {
          // Ignore
        }
        this.finalizeClosed(code, reason);
        return;
      }

      // Handle data frames & fragmentation
      if (opcode === OPCODE_TEXT || opcode === OPCODE_BINARY) {
        if (this.fragmentOpcode !== null) {
          this.failProtocol(1002, "expected_continuation_frame");
          return;
        }
        if (fin) {
          this.emitMessage(opcode, payload);
        } else {
          this.fragmentOpcode = opcode;
          this.fragmentChunks = [payload];
          this.fragmentTotalBytes = payload.byteLength;
        }
        continue;
      }

      if (opcode === OPCODE_CONTINUATION) {
        if (this.fragmentOpcode === null) {
          this.failProtocol(1002, "unexpected_continuation_frame");
          return;
        }
        this.fragmentTotalBytes += payload.byteLength;
        if (this.fragmentTotalBytes > this.maxFrameBytes) {
          this.failProtocol(1009, "message_too_big");
          return;
        }
        this.fragmentChunks.push(payload);
        if (fin) {
          const assembled = Buffer.concat(this.fragmentChunks, this.fragmentTotalBytes);
          const finalOpcode = this.fragmentOpcode;
          this.fragmentOpcode = null;
          this.fragmentChunks = [];
          this.fragmentTotalBytes = 0;
          this.emitMessage(finalOpcode, assembled);
        }
        continue;
      }

      this.failProtocol(1002, "unsupported_opcode");
      return;
    }
  }
}

export function rejectWebSocketUpgrade(
  socket: Duplex,
  status: number,
  body: Record<string, unknown>,
  extraHeaders?: Record<string, string>,
): void {
  const statusText = HTTP_STATUS_TEXT[status] ?? "Error";
  const payload = JSON.stringify(body);
  const lines = [
    `HTTP/1.1 ${status} ${statusText}`,
    "Content-Type: application/json",
    `Content-Length: ${Buffer.byteLength(payload, "utf8")}`,
    "Connection: close",
  ];
  if (extraHeaders) {
    for (const [k, v] of Object.entries(extraHeaders)) {
      lines.push(`${k}: ${v}`);
    }
  }
  try {
    socket.write(`${lines.join("\r\n")}\r\n\r\n${payload}`);
  } catch {
    // Ignore
  }
  try {
    socket.end();
  } catch {
    // Ignore
  }
}

export interface UpgradeWebSocketOptions {
  maxFrameBytes?: number;
  /** Choose a Sec-WebSocket-Protocol to echo, or return null to omit the header. */
  selectProtocol?: (offered: string[]) => string | null;
  onMessage?: DevWebSocketMessageListener;
  onClose?: DevWebSocketCloseListener;
  onError?: DevWebSocketErrorListener;
}

/**
 * Validate and perform an RFC 6455 HTTP -> WebSocket upgrade on a Node `http.Server` `upgrade` event.
 * Returns a `DevWebSocket` instance on success, or `null` if the handshake was rejected with 400.
 */
export function upgradeWebSocket(
  req: IncomingMessage,
  socket: Duplex,
  head: Buffer,
  options: UpgradeWebSocketOptions = {},
): DevWebSocket | null {
  const upgradeHeader = req.headers.upgrade;
  const wsKeyHeader = req.headers["sec-websocket-key"];
  const wsKey = Array.isArray(wsKeyHeader) ? wsKeyHeader[0] : wsKeyHeader;

  if (
    req.method !== "GET" ||
    typeof upgradeHeader !== "string" ||
    upgradeHeader.toLowerCase() !== "websocket" ||
    typeof wsKey !== "string" ||
    wsKey.trim().length === 0
  ) {
    rejectWebSocketUpgrade(socket, 400, {
      error: "invalid",
      message: "Invalid WebSocket upgrade request.",
    });
    return null;
  }

  const accept = computeWebSocketAccept(wsKey);
  const offeredProtocols = parseWebSocketProtocols(req.headers["sec-websocket-protocol"]);
  const selectedProtocol = options.selectProtocol
    ? options.selectProtocol(offeredProtocols)
    : offeredProtocols.includes(WS_SUBPROTOCOL_V1)
      ? WS_SUBPROTOCOL_V1
      : null;

  const responseLines = [
    "HTTP/1.1 101 Switching Protocols",
    "Upgrade: websocket",
    "Connection: Upgrade",
    `Sec-WebSocket-Accept: ${accept}`,
  ];
  if (selectedProtocol) {
    responseLines.push(`Sec-WebSocket-Protocol: ${selectedProtocol}`);
  }

  // Disable Nagle's algorithm when socket is a net.Socket
  const maybeNetSocket = socket as Duplex & { setNoDelay?: (noDelay?: boolean) => void };
  maybeNetSocket.setNoDelay?.(true);

  socket.write(`${responseLines.join("\r\n")}\r\n\r\n`);

  return new DevWebSocket(socket, {
    maxFrameBytes: options.maxFrameBytes,
    protocol: selectedProtocol ?? "",
    head,
    onMessage: options.onMessage,
    onClose: options.onClose,
    onError: options.onError,
  });
}

export function attachWebSocketServer(
  server: HttpServer,
  onConnection: (ws: DevWebSocket, req: IncomingMessage) => void,
  options: UpgradeWebSocketOptions = {},
): void {
  server.on("upgrade", (req, socket, head) => {
    const ws = upgradeWebSocket(req, socket, head, options);
    if (ws) {
      onConnection(ws, req);
    }
  });
}

export interface ParsedRawHttpUpgrade {
  method: string;
  url: string;
  headers: Record<string, string>;
  ws: DevWebSocket;
}

/**
 * Perform an RFC 6455 upgrade directly on a raw TCP `Duplex` socket given a buffer
 * containing the HTTP/1.1 upgrade request headers (and any trailing frame bytes).
 * Works identically on both Node.js and Bun.
 */
export function upgradeRawWebSocket(
  socket: Duplex,
  rawBuffer: Buffer,
  options: UpgradeWebSocketOptions = {},
): ParsedRawHttpUpgrade | null {
  const headerEnd = rawBuffer.indexOf("\r\n\r\n");
  if (headerEnd === -1) {
    rejectWebSocketUpgrade(socket, 400, { error: "invalid", message: "Incomplete HTTP upgrade request." });
    return null;
  }

  const headerText = rawBuffer.subarray(0, headerEnd).toString("utf8");
  const head = rawBuffer.subarray(headerEnd + 4);
  const lines = headerText.split("\r\n");
  const requestLine = lines[0] ?? "";
  const [method = "", url = "/"] = requestLine.split(" ");
  const headers: Record<string, string> = {};

  for (let i = 1; i < lines.length; i += 1) {
    const line = lines[i]!;
    const colon = line.indexOf(":");
    if (colon <= 0) continue;
    const key = line.slice(0, colon).trim().toLowerCase();
    const val = line.slice(colon + 1).trim();
    headers[key] = headers[key] ? `${headers[key]}, ${val}` : val;
  }

  const fakeReq = { method, url, headers } as unknown as IncomingMessage;
  const ws = upgradeWebSocket(fakeReq, socket, head, options);
  if (!ws) return null;
  return { method, url, headers, ws };
}

/**
 * Create a standalone zero-dependency RFC 6455 WebSocket server over `node:net`.
 * Runs identically on both Node.js and Bun.
 */
export function createRawWebSocketServer(
  onConnection: (ws: DevWebSocket, info: { method: string; url: string; headers: Record<string, string> }) => void,
  options: UpgradeWebSocketOptions = {},
): NetServer {
  return createNetServer((socket: NetSocket) => {
    let upgraded = false;
    let headerBuf: Buffer = Buffer.alloc(0);

    const onHeaderData = (chunk: Buffer | string) => {
      if (upgraded) return;
      const buf = typeof chunk === "string" ? Buffer.from(chunk, "utf8") : chunk;
      headerBuf = headerBuf.byteLength === 0 ? Buffer.from(buf) : Buffer.concat([headerBuf, buf]);
      if (headerBuf.byteLength > 16 * 1024) {
        socket.off("data", onHeaderData);
        rejectWebSocketUpgrade(socket, 400, { error: "invalid", message: "Upgrade headers too large." });
        return;
      }
      if (headerBuf.indexOf("\r\n\r\n") === -1) return;
      upgraded = true;
      socket.off("data", onHeaderData);
      const result = upgradeRawWebSocket(socket, headerBuf, options);
      if (result) {
        onConnection(result.ws, {
          method: result.method,
          url: result.url,
          headers: result.headers,
        });
      }
    };

    socket.on("data", onHeaderData);
    socket.on("error", () => {
      // Ignore pre-upgrade socket errors
    });
  });
}
