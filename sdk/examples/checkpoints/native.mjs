// One ordered batch at a time. Persist the batch before sending. On a lost
// connection retry the SAME client, sequence and operations with a fresh JWT.
// Start a new random client ID for each independent writer.
export function commitBatch({ base, publishableKey, token, doc }, batch) {
  const url = new URL(base + "/docs/ws");
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  url.searchParams.set("doc", doc);
  url.searchParams.set("clients", batch.c);
  const payload = JSON.stringify(batch);
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url, [
      "durango-live.v1", "durango-live.pk." + publishableKey, "durango-live.auth." + token,
    ]);
    const timer = setTimeout(() => finish("Unconfirmed write"), 15000);
    function finish(error) {
      clearTimeout(timer);
      ws.onclose = ws.onmessage = ws.onerror = null;
      ws.close();
      if (error) reject(Error(error));
      else resolve();
    }
    ws.onclose = event => finish("Disconnected " + event.code);
    ws.onerror = () => finish("Connection failed");
    ws.onmessage = ({ data }) => {
      try {
        const msg = JSON.parse(data);
        if (msg.t === "state") {
          if (msg.ro) return finish("Read only");
          if (msg.saved[batch.c] >= batch.n) return finish();
          if (!(msg.seen[batch.c] >= batch.n)) ws.send(payload);
        } else if (msg.t === "reject") finish(msg.error);
        else if (msg.t === "saved" && msg.b.some(([c, n]) => c === batch.c && n >= batch.n)) finish();
      } catch { finish("Invalid response"); }
    };
  });
}
