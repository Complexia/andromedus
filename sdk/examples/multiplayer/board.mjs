import { $, canvas, ctx as c, box, oval, label, color, name, point, palette, say, ask } from "./ui.mjs";

export default function board({ id, room, stream, watch, mutate, createMark, online, ready }) {
  const key = "pinboard:" + room + ":" + id;
  let queue = JSON.parse(localStorage.getItem(key) || "[]"),
    saving = new Set(),
    remote = [],
    active,
    tool = "pen",
    ink = 0;
  const pens = ["#223044", "#e34f34", "#087fbb", "#7544c3", "#118456"];
  const peers = new Map();
  $("#panel").innerHTML =
    '<small>Board activity</small><h2 id="total"></h2><div id="sync"></div><p>Draw together or choose Note and tap anywhere. Drag any saved note with Move. Undo removes your most recent mark.</p><h2>Try it offline</h2><p>Click Connected, sketch a line, then reconnect. Pending edits stay on this device until acknowledged.</p>';
  $("#toolbar").innerHTML =
    ["pen", "note", "move"]
      .map((t) => '<button data-tool="' + t + '">' + t[0].toUpperCase() + t.slice(1) + "</button>")
      .join("") +
    pens
      .map(
        (p, i) =>
          '<button aria-label="' +
          ["Black", "Red", "Blue", "Purple", "Green"][i] +
          '" class="swatch" style="background:' +
          p +
          '" data-ink="' +
          i +
          '"></button>',
      )
      .join("") +
    '<button id="undo">Undo</button>';
  function controls() {
    for (const b of document.querySelectorAll("[data-tool]"))
      b.classList.toggle("selected", b.dataset.tool === tool);
    for (const b of document.querySelectorAll("[data-ink]"))
      b.setAttribute("aria-pressed", String(Number(b.dataset.ink) === ink));
    canvas.style.cursor = tool === "move" ? "grab" : "crosshair";
  }
  $("#toolbar").onclick = (e) => {
    const a = e.target.dataset;
    if (a.tool) tool = a.tool;
    if (a.ink !== undefined) ink = Number(a.ink);
    controls();
  };
  controls();
  function marks() {
    const map = new Map(remote.map((m) => [m.key, m]));
    for (const { edit } of queue) {
      if (edit.removed) map.delete(edit.key);
      else map.set(edit.key, { ...edit, owner: map.get(edit.key)?.owner ?? id });
    }
    return [...map.values()];
  }
  function persist() {
    localStorage.setItem(key, JSON.stringify(queue));
    $("#sync").textContent = queue.length
      ? queue.length + " pending edit" + (queue.length === 1 ? "" : "s")
      : "In sync";
    $("#undo").disabled = !!queue.length || !remote.some((m) => m.owner === id);
    paint();
  }
  let retry;
  function flush() {
    if (!online()) return;
    clearTimeout(retry);
    // Preserve order for edits to one mark. Other strokes need not wait for
    // a slow acknowledgment. Never send two copies of an outstanding edit.
    for (const item of queue) {
      if (saving.size >= 3) break;
      if (saving.has(item.edit.key)) continue;
      saving.add(item.edit.key);
      void submit(item);
    }
  }
  async function submit(item) {
    const { op, edit } = item;
    let done = false;
    try {
      const data = { removed: false, ...edit };
      const status = !edit.rev && !edit.removed ? await createMark(data) : await mutate("apply", data, op);
      done = true;
      if (status === "conflict") say("That mark changed on another screen. Kept the newer version.");
      if (status === "full") say("Board full. Choose another room to keep drawing.");
    } catch (e) {
      done = ["invalid", "forbidden", "limit_exceeded"].includes(e.code);
      say(done ? e.message : "Edits queued. Retrying when connected.");
    } finally {
      saving.delete(edit.key);
      if (done) {
        queue.splice(queue.indexOf(item), 1);
        persist();
        flush();
      } else {
        clearTimeout(retry);
        retry = setTimeout(flush, 3000);
      }
    }
  }
  function save(mark) {
    const { owner, _id, ...edit } = mark;
    queue.push({ edit, op: crypto.randomUUID() });
    persist();
    flush();
  }
  $("#undo").onclick = () => {
    const last = remote.findLast((m) => m.owner === id);
    if (last) save({ ...last, removed: true });
  };
  const cursors = stream(15, (samples) => {
    for (const { data, userId } of samples) {
      if (userId === id || data.length !== 4) continue;
      const v = new DataView(data.buffer, data.byteOffset, 4);
      peers.set(userId, { x: v.getUint16(0), y: v.getUint16(2), at: performance.now() });
    }
    paint();
  });
  ready(() => {
    say("Everyone in this room can draw and move notes.");
    flush();
  });
  function render(m) {
    if (m.body.startsWith("#")) {
      box(c, m.x + 3, m.y + 5, 192, 120, 3, "#0002");
      box(c, m.x, m.y, 192, 120, 3, palette[m.ink]);
      box(c, m.x + 67, m.y - 6, 58, 15, 1, "#fff9");
      const lines = m.body.slice(1).match(/.{1,20}/gu) ?? [];
      lines.forEach((text, i) => {
        c.font = "bold 16px system-ui";
        c.fillStyle = "#243249";
        c.textAlign = "left";
        c.fillText(text, m.x + 12, m.y + 30 + 20 * i, 168);
      });
      label(c, m.owner === id ? "You" : name(m.owner), m.x + 12, m.y + 110, 11, "#19272c", "left");
      return;
    }
    const p = JSON.parse(m.body);
    c.strokeStyle = pens[m.ink];
    c.lineWidth = 5;
    c.lineJoin = c.lineCap = "round";
    c.beginPath();
    for (let i = 0; i < p.length; i += 2) c.lineTo(p[i], p[i + 1]);
    c.stroke();
    oval(c, p[0], p[1], 2.5, 2.5, pens[m.ink]);
  }
  function paint() {
    c.fillStyle = "#fffdf6";
    c.fillRect(0, 0, 960, 540);
    c.fillStyle = "#d2d8d2";
    for (let x = 12; x < 960; x += 24) for (let y = 12; y < 540; y += 24) c.fillRect(x, y, 2, 2);
    const all = marks();
    $("#total").textContent = all.length + " mark" + (all.length === 1 ? "" : "s");
    if (!all.length && !active) label(c, "Draw a line or add a note", 480, 274, 26, "#85928c");
    for (const m of all) if (m.key !== active?.mark.key) render(m);
    if (active) render(active.mark);
    for (const [uid, p] of peers) {
      if (performance.now() - p.at > 2400) {
        peers.delete(uid);
        continue;
      }
      oval(c, p.x, p.y, 6, 6, "#172633");
      box(c, p.x + 9, p.y + 6, 96, 24, 6, color(uid), "#172633");
      label(c, name(uid), p.x + 57, p.y + 23, 13);
    }
  }
  setInterval(() => {
    if (peers.size) paint();
  }, 600);
  const clamp = (n, max) => Math.max(0, Math.min(n, max));
  canvas.onpointerdown = async (e) => {
    if (active || e.button !== 0) return;
    const [x, y] = point(e);
    const mark = {
      key: crypto.randomUUID(),
      owner: id,
      x: 0,
      y: 0,
      rev: 0,
      removed: false,
      ink,
      body: JSON.stringify([x, y]),
    };
    if (tool === "note") {
      const text = await ask("Add a note");
      if (text) save({ ...mark, body: "#" + text, x: clamp(x - 96, 768), y: clamp(y - 60, 420) });
      return;
    }
    if (tool === "move") {
      const hit = remote.findLast(
        (m) => m.body.startsWith("#") && x >= m.x && x < m.x + 192 && y >= m.y && y < m.y + 120,
      );
      if (!hit || queue.some((q) => q.edit.key === hit.key)) return say("Choose a saved note.");
      active = { mark: { ...hit }, dx: x - hit.x, dy: y - hit.y };
    } else active = { mark };
    active.pointer = e.pointerId;
    canvas.setPointerCapture(e.pointerId);
    paint();
  };
  canvas.onpointermove = (e) => {
    const [x, y] = point(e);
    cursors.send(Uint8Array.of(x >> 8, x, y >> 8, y));
    if (active?.pointer !== e.pointerId) return;
    const m = active.mark;
    if (m.body.startsWith("#")) {
      m.x = clamp(x - active.dx, 768);
      m.y = clamp(y - active.dy, 420);
    } else {
      const pts = JSON.parse(m.body);
      if (Math.hypot(x - pts.at(-2), y - pts.at(-1)) < 3) return;
      pts.push(x, y);
      if (pts.length > 72) {
        // Drop the least significant corner, keeping both endpoints.
        let smallest = Infinity,
          drop;
        for (let i = 2; i < pts.length - 2; i += 2) {
          const area = Math.abs(
            (pts[i] - pts[i - 2]) * (pts[i + 3] - pts[i - 1]) -
              (pts[i + 1] - pts[i - 1]) * (pts[i + 2] - pts[i - 2]),
          );
          if (area < smallest) {
            smallest = area;
            drop = i;
          }
        }
        pts.splice(drop, 2);
      }
      m.body = JSON.stringify(pts);
    }
    paint();
  };
  canvas.onpointerup = (e) => {
    if (active?.pointer !== e.pointerId) return;
    const { mark } = active;
    active = null;
    save(mark);
  };
  canvas.onlostpointercapture = () => {
    active = null;
    paint();
  };
  watch("list", (rows) => {
    remote = rows;
    persist();
  });
  persist();
}
