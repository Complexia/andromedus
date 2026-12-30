// Use local physics for the player. A missing connection only hides rivals.
export function rivals(client, room, ownId, restricted = true) {
  const peers = new Map();
  const stream = client.stream(room, {
    restricted, hz: 10,
    onBatch(samples) {
      const now = performance.now();
      for (const { userId, data } of samples) {
        if (userId === ownId || data.byteLength !== 16) continue;
        const view = new DataView(data.buffer, data.byteOffset, 16);
        const point = [0, 4, 8, 12].map(offset => view.getFloat32(offset, true));
        if (!point.every(Number.isFinite)) continue;
        peers.set(userId, { from: peers.get(userId)?.to ?? point, to: point, time: now });
      }
    },
  });
  const bytes = new Uint8Array(16);
  const view = new DataView(bytes.buffer);
  const last = new Uint8Array(16);
  let heartbeat = 0;
  return {
    update(x, y, z, yaw) {
      view.setFloat32(0, x, true);
      view.setFloat32(4, y, true);
      view.setFloat32(8, z, true);
      view.setFloat32(12, yaw, true);
      // A parked rival needs only two heartbeats per second.
      const now = performance.now();
      if (now < heartbeat && last.every((byte, i) => byte === bytes[i])) return false;
      if (!stream.send(bytes)) return false;
      last.set(bytes);
      heartbeat = now + 500;
      return true;
    },
    draw(render) {
      const now = performance.now();
      for (const [id, { from, to, time }] of peers) {
        if (now - time > 1000) { peers.delete(id); continue; }
        const t = Math.min(1, (now - time) / 100);
        const turn = to[3] - from[3];
        const lerp = i => from[i] + (to[i] - from[i]) * t;
        render(id, lerp(0), lerp(1), lerp(2), from[3] + Math.atan2(Math.sin(turn), Math.cos(turn)) * t);
      }
    },
    close() { stream.close(); peers.clear(); },
  };
}
