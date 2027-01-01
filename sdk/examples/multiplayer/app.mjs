import { AndromedusClient, makeFunctionReference as ref } from "andromedus";
import race from "./race.mjs";
import board from "./board.mjs";
import camp from "./camp.mjs";
import { $, name, color, ask, say } from "./ui.mjs";

const apps = {
  race: [race, "Switchback", "01   /   Time trial", "Streams + verified replay"],
  board: [board, "Pinboard", "02   /   Shared canvas", "Live cursors + reactive queries"],
  camp: [camp, "Ember Isle", "03   /   Co-op survival", "Atomic mutations + persistent inventory"],
};
const params = new URLSearchParams(location.search);
const app = Object.hasOwn(apps, params.get("app")) ? params.get("app") : "race";
const room = /^[a-z0-9-]{1,32}$/.test(params.get("room") || "") ? params.get("room") : "meadow";
const seat = /^[0-9a-f-]{36}$/.test(params.get("seat") || "") ? params.get("seat") : "home";
const url = (page, group = room, slot = seat) =>
  "?" + new URLSearchParams({ app: page, room: group, seat: slot });
const [launch, title, category, tech] = apps[app];
for (const key of Object.keys(apps)) $("#" + key).href = url(key);
$("#" + app).setAttribute("aria-current", "page");
$("h1").textContent = title;
document.title = title + " · Andromedus Playroom";
$("#category").textContent = category;
$("#tech").textContent = tech;
$("#invite").href = url(app, room, crypto.randomUUID());
$("#invite").onclick = () => {
  $("#invite").href = url(app, room, crypto.randomUUID());
};
$("#room").textContent = "Room · " + room + " ↗";
$("#room").onclick = async () => {
  const next = await ask("Join or create a room", room, 32, "[a-z0-9\\-]{1,32}");
  if (next) location.href = url(app, next);
};

async function boot() {
  const slot = "playroom:" + seat;
  const seed = localStorage.getItem(slot) || crypto.randomUUID();
  localStorage.setItem(slot, seed);
  async function join() {
    const response = await fetch("/join?room=" + room, {
      method: "POST",
      headers: { "x-player": seed },
    });
    if (!response.ok) throw Error("Could not join");
    return response.json();
  }
  const { id, project, publishableKey, url, token } = await join();
  let first = token;
  $("#avatar").style.background = color(id);
  $("#avatar").textContent = name(id)[0];
  $("#player").textContent = name(id);
  const link = $("#link");
  let paused = false,
    online = false;
  const listeners = [];
  const client = new AndromedusClient({
    project,
    publishableKey,
    url,
    getToken: async () => {
      const cached = first;
      first = null;
      return cached ?? (await join()).token;
    },
    onReady: () => {
      online = true;
      link.className = "live";
      link.textContent = "Connected";
      listeners.forEach((f) => f());
    },
  });
  client.onStatus((status) => {
    if (status === "connected") return;
    online = false;
    link.className = "";
    link.textContent = paused ? "Reconnect" : "Connecting…";
  });
  client.onError((error) => say(error.message));
  link.onclick = () => {
    paused = !paused;
    if (paused) {
      client.disconnect();
      link.textContent = "Reconnect";
      say("Disconnected. Click Reconnect to return.");
    } else {
      say("Rejoining…");
      client.connect();
    }
  };
  window.addEventListener("pagehide", () => client.dispose());
  window.addEventListener("pageshow", (e) => {
    if (e.persisted) location.reload();
  });
  launch({
    id,
    room,
    online: () => online,
    ready: (f) => listeners.push(f),
    stream: (hz, onBatch) => client.stream(app + "-" + room, { restricted: true, hz, onBatch }),
    watch: (path, fn) => client.watchQuery(ref(app + ":" + path), { room }, fn, (e) => say(e.message)),
    // Pinboard creates use their permanent unique mark key as the receipt.
    createMark: (data) => client.mutation(ref("board:apply"), { ...data, room }),
    mutate: (path, data, op = crypto.randomUUID()) =>
      client.mutationWithId(op, ref(app + ":" + path), { ...data, room }),
  });
  client.connect();
}
boot().catch((e) => say(e.message + " · Reload to try again."));
