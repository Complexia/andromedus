import { describe, expect, test } from "bun:test";
import type { AddressInfo } from "node:net";
import { connect as netConnect } from "node:net";
import {
  computeWebSocketAccept,
  createRawWebSocketServer,
  encodeWebSocketFrame,
  type DevWebSocket,
} from "./dev-ws.js";
import { WS_SUBPROTOCOL_V1 } from "./types.js";

// RFC 6455 section 1.3 example handshake.
const exampleNonce = "dGhlIHNhbXBsZSBub25jZQ==";

function encodeMaskedClientFrame(opcode: number, payload: Buffer, fin = true, mask = Buffer.from([0x37, 0xfa, 0x21, 0x3d])): Buffer {
  const len = payload.byteLength;
  let headerLen = 2;
  if (len >= 126 && len <= 0xffff) headerLen = 4;
  else if (len > 0xffff) headerLen = 10;

  const frame = Buffer.allocUnsafe(headerLen + 4 + len);
  frame[0] = (fin ? 0x80 : 0x00) | (opcode & 0x0f);
  if (len < 126) {
    frame[1] = 0x80 | len;
  } else if (len <= 0xffff) {
    frame[1] = 0x80 | 126;
    frame.writeUInt16BE(len, 2);
  } else {
    frame[1] = 0x80 | 127;
    frame.writeUInt32BE(Math.floor(len / 0x1_0000_0000), 2);
    frame.writeUInt32BE(len >>> 0, 6);
  }
  mask.copy(frame, headerLen);
  for (let i = 0; i < len; i += 1) {
    frame[headerLen + 4 + i] = payload[i]! ^ mask[i & 3]!;
  }
  return frame;
}

function decodeServerFrames(buf: Buffer): Array<{ fin: boolean; opcode: number; payload: Buffer }> {
  const frames: Array<{ fin: boolean; opcode: number; payload: Buffer }> = [];
  let offset = 0;
  while (offset + 2 <= buf.byteLength) {
    const b0 = buf[offset]!;
    const b1 = buf[offset + 1]!;
    const fin = (b0 & 0x80) !== 0;
    const opcode = b0 & 0x0f;
    let len = b1 & 0x7f;
    let hdr = 2;
    if (len === 126) {
      if (offset + 4 > buf.byteLength) break;
      len = buf.readUInt16BE(offset + 2);
      hdr = 4;
    } else if (len === 127) {
      if (offset + 10 > buf.byteLength) break;
      len = buf.readUInt32BE(offset + 2) * 0x1_0000_0000 + buf.readUInt32BE(offset + 6);
      hdr = 10;
    }
    if (offset + hdr + len > buf.byteLength) break;
    frames.push({
      fin,
      opcode,
      payload: Buffer.from(buf.subarray(offset + hdr, offset + hdr + len)),
    });
    offset += hdr + len;
  }
  return frames;
}

async function startEchoServer(maxFrameBytes?: number) {
  const received: Array<string | Uint8Array> = [];
  const closed: Array<{ code: number; reason: string }> = [];
  const sockets: DevWebSocket[] = [];
  const server = createRawWebSocketServer(
    (ws) => {
      sockets.push(ws);
      ws.onMessage((data) => {
        received.push(data);
        ws.send(data);
      });
      ws.onClose((code, reason) => {
        closed.push({ code, reason });
      });
    },
    { maxFrameBytes },
  );

  const port = await new Promise<number>((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      resolve((server.address() as AddressInfo).port);
    });
  });

  return {
    port,
    received,
    closed,
    sockets,
    close: async () => {
      for (const s of sockets) s.close(1000);
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

describe("dev-ws RFC 6455 WebSocket server", () => {
  test("computes RFC 6455 §1.3 test vector Sec-WebSocket-Accept", () => {
    expect(computeWebSocketAccept(exampleNonce)).toBe("s3pPLMBiTxaQ9kYGzzhZRbK+xOo=");
  });

  test("handles handshake, subprotocol echo, masked text, fragmentation, ping/pong, and close", async () => {
    const srv = await startEchoServer();
    try {
      const socket = netConnect({ host: "127.0.0.1", port: srv.port });
      let rawChunks = Buffer.alloc(0);

      const waitForData = async (predicate: (buf: Buffer) => boolean, timeoutMs = 2000) => {
        const deadline = Date.now() + timeoutMs;
        while (Date.now() < deadline) {
          if (predicate(rawChunks)) return rawChunks;
          await new Promise((r) => setTimeout(r, 10));
        }
        throw new Error("Timed out waiting for socket data");
      };

      socket.on("data", (chunk: Buffer) => {
        rawChunks = Buffer.concat([rawChunks, chunk]);
      });

      const key = exampleNonce;
      socket.write(
        [
          "GET /ws HTTP/1.1",
          `Host: 127.0.0.1:${srv.port}`,
          "Upgrade: websocket",
          "Connection: Upgrade",
          `Sec-WebSocket-Key: ${key}`,
          "Sec-WebSocket-Version: 13",
          `Sec-WebSocket-Protocol: ${WS_SUBPROTOCOL_V1}, durango-live.pk.test`,
          "",
          "",
        ].join("\r\n"),
      );

      await waitForData((buf) => buf.includes("\r\n\r\n"));
      const sepIdx = rawChunks.indexOf("\r\n\r\n");
      const headerText = rawChunks.subarray(0, sepIdx).toString("utf8");
      rawChunks = Buffer.from(rawChunks.subarray(sepIdx + 4));

      expect(headerText).toContain("HTTP/1.1 101 Switching Protocols");
      expect(headerText).toContain("Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=");
      expect(headerText).toContain(`Sec-WebSocket-Protocol: ${WS_SUBPROTOCOL_V1}`);

      // Send a fragmented text message with an interleaved ping control frame!
      const frag1 = encodeMaskedClientFrame(0x1, Buffer.from("hello "), false);
      const ping = encodeMaskedClientFrame(0x9, Buffer.from("hb"), true);
      const frag2 = encodeMaskedClientFrame(0x0, Buffer.from("world!"), true);
      socket.write(Buffer.concat([frag1, ping, frag2]));

      // Also send a medium (>125 bytes, 16-bit extended length) payload
      const mediumText = "x".repeat(300);
      socket.write(encodeMaskedClientFrame(0x1, Buffer.from(mediumText), true));

      await waitForData((buf) => decodeServerFrames(buf).length >= 3);
      const frames = decodeServerFrames(rawChunks);

      // Frame 0: Pong echoing "hb"
      expect(frames[0]!.opcode).toBe(0xa);
      expect(frames[0]!.payload.toString("utf8")).toBe("hb");

      // Frame 1: Reassembled fragmented text "hello world!"
      expect(frames[1]!.opcode).toBe(0x1);
      expect(frames[1]!.payload.toString("utf8")).toBe("hello world!");

      // Frame 2: 16-bit extended length echo
      expect(frames[2]!.opcode).toBe(0x1);
      expect(frames[2]!.payload.toString("utf8")).toBe(mediumText);

      // Send close frame (1000, "bye")
      const closePayload = Buffer.alloc(5);
      closePayload.writeUInt16BE(1000, 0);
      closePayload.write("bye", 2, "utf8");
      socket.write(encodeMaskedClientFrame(0x8, closePayload, true));

      await new Promise((r) => setTimeout(r, 40));
      expect(srv.closed).toEqual([{ code: 1000, reason: "bye" }]);
      socket.destroy();
    } finally {
      await srv.close();
    }
  });

  test("rejects unmasked client frames with 1002 and oversized frames with 1009", async () => {
    const srv = await startEchoServer(64);
    try {
      // 1. Unmasked frame -> 1002
      const s1 = netConnect({ host: "127.0.0.1", port: srv.port });
      let s1Buf = Buffer.alloc(0);
      s1.on("data", (c: Buffer) => {
        s1Buf = Buffer.concat([s1Buf, c]);
      });
      s1.write(
        "GET /ws HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: " + exampleNonce + "\r\nSec-WebSocket-Version: 13\r\n\r\n",
      );
      await new Promise((r) => setTimeout(r, 40));
      // Send unmasked server-style frame from client
      s1.write(encodeWebSocketFrame(0x1, Buffer.from("nope"), true));
      await new Promise((r) => setTimeout(r, 50));
      expect(srv.closed[0]?.code).toBe(1002);
      s1.destroy();

      // 2. Oversized frame (>64 bytes) -> 1009
      const s2 = netConnect({ host: "127.0.0.1", port: srv.port });
      s2.write(
        "GET /ws HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: " + exampleNonce + "\r\nSec-WebSocket-Version: 13\r\n\r\n",
      );
      await new Promise((r) => setTimeout(r, 40));
      s2.write(encodeMaskedClientFrame(0x1, Buffer.alloc(100, 0x61), true));
      await new Promise((r) => setTimeout(r, 50));
      expect(srv.closed[1]?.code).toBe(1009);
      s2.destroy();
    } finally {
      await srv.close();
    }
  });

  test("interoperates seamlessly with native global WebSocket client including large (>64KB) payloads", async () => {
    const srv = await startEchoServer();
    try {
      const ws = new WebSocket(`ws://127.0.0.1:${srv.port}/ws`, [WS_SUBPROTOCOL_V1]);
      const received: string[] = [];

      await new Promise<void>((resolve, reject) => {
        ws.addEventListener("open", () => {
          expect(ws.protocol).toBe(WS_SUBPROTOCOL_V1);
          ws.send("ping-text");
          ws.send("A".repeat(70_000)); // > 65535 -> triggers 64-bit length encoding!
        });
        ws.addEventListener("message", (ev) => {
          received.push(String(ev.data));
          if (received.length === 2) resolve();
        });
        ws.addEventListener("error", (err) => reject(err));
      });

      expect(received[0]).toBe("ping-text");
      expect(received[1]).toHaveLength(70_000);
      ws.close(1000, "done");
      await new Promise((r) => setTimeout(r, 30));
    } finally {
      await srv.close();
    }
  });

  test("amortized chunk parser handles byte-by-byte fragmented frames, pipelined bursts, and large multi-chunk frames", async () => {
    const srv = await startEchoServer();
    try {
      const socket = netConnect({ host: "127.0.0.1", port: srv.port });
      let rawChunks = Buffer.alloc(0);

      const waitForData = async (predicate: (buf: Buffer) => boolean, timeoutMs = 3000) => {
        const deadline = Date.now() + timeoutMs;
        while (Date.now() < deadline) {
          if (predicate(rawChunks)) return rawChunks;
          await new Promise((r) => setTimeout(r, 10));
        }
        throw new Error("Timed out waiting for socket data");
      };

      socket.on("data", (chunk: Buffer) => {
        rawChunks = Buffer.concat([rawChunks, chunk]);
      });

      socket.write(
        [
          "GET /ws HTTP/1.1",
          `Host: 127.0.0.1:${srv.port}`,
          "Upgrade: websocket",
          "Connection: Upgrade",
          "Sec-WebSocket-Key: " + exampleNonce,
          "Sec-WebSocket-Version: 13",
          "",
          "",
        ].join("\r\n"),
      );

      await waitForData((buf) => buf.includes("\r\n\r\n"));
      const sepIdx = rawChunks.indexOf("\r\n\r\n");
      rawChunks = Buffer.from(rawChunks.subarray(sepIdx + 4));

      // 1. Single frame trickled across 3-byte TCP chunks (splitting header, 16-bit length, mask, and payload)
      const tricklePayload = "trickle-".repeat(25); // 200 bytes -> 16-bit extended length
      const trickleFrame = encodeMaskedClientFrame(0x1, Buffer.from(tricklePayload), true);
      for (let i = 0; i < trickleFrame.byteLength; i += 3) {
        socket.write(trickleFrame.subarray(i, Math.min(i + 3, trickleFrame.byteLength)));
        await new Promise((r) => setTimeout(r, 1));
      }

      // 2. Pipelined burst of 150 frames in ONE single TCP write
      const burstFrames: Buffer[] = [];
      for (let i = 0; i < 150; i += 1) {
        burstFrames.push(encodeMaskedClientFrame(0x1, Buffer.from(`msg-${i}`), true));
      }
      socket.write(Buffer.concat(burstFrames));

      // 3. Large (>128 KiB) frame split across 100 chunks
      const largePayload = "Z".repeat(131_072);
      const largeFrame = encodeMaskedClientFrame(0x1, Buffer.from(largePayload), true);
      const chunkStep = Math.ceil(largeFrame.byteLength / 100);
      for (let i = 0; i < largeFrame.byteLength; i += chunkStep) {
        socket.write(largeFrame.subarray(i, Math.min(i + chunkStep, largeFrame.byteLength)));
      }

      await waitForData((buf) => decodeServerFrames(buf).length >= 152);
      const frames = decodeServerFrames(rawChunks);
      expect(frames).toHaveLength(152);
      expect(frames[0]!.payload.toString("utf8")).toBe(tricklePayload);
      for (let i = 0; i < 150; i += 1) {
        expect(frames[i + 1]!.payload.toString("utf8")).toBe(`msg-${i}`);
      }
      expect(frames[151]!.payload.toString("utf8")).toBe(largePayload);

      socket.destroy();
    } finally {
      await srv.close();
    }
  });
});
