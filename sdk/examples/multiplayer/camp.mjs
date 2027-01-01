import { $, canvas, ctx as c, box, oval, label, pine, name, point, say } from "./ui.mjs";
import { sites } from "./island.mjs";

export default function camp({ watch, mutate, online, ready, id }) {
  let snap,
    pending = false;
  const buttons = [
    ["stoke", "Feed fire · 1 wood"],
    ["axe", "Craft axe · wood + rock"],
    ["build", "Raise signal · 1 of each"],
    ["restart", "New expedition"],
  ];
  $("#toolbar").innerHTML = buttons
    .map(([key, title]) => '<button id="' + key + '">' + title + "</button>")
    .join("");
  $("#build").className = "primary";
  $("#panel").innerHTML =
    '<small id="day"></small><h2 id="fire"></h2><div id="bag"></div><p>Tap resources or press 1–8 to gather. Build three signal towers before the fire dies. Each move costs one flame, every sixth costs three. An axe doubles wood.</p><div id="log"></div>';
  async function act(action) {
    if (!snap || pending) return;
    if (!online()) return say("Reconnect before spending resources.");
    pending = true;
    try {
      const ok = await mutate("act", { action, revision: snap.revision });
      say(ok ? "Camp saved." : "Camp changed or that resource is resting. Choose again.");
    } catch (e) {
      say(e.message);
    } finally {
      pending = false;
    }
  }
  for (const [key] of buttons) $("#" + key).onclick = () => act(key);
  window.onkeydown = (e) => {
    if (!e.repeat && !e.ctrlKey && !e.metaKey && !$("dialog").open && /^[1-8]$/.test(e.key))
      act(String(Number(e.key) - 1));
  };
  canvas.style.cursor = "pointer";
  canvas.onpointerdown = (e) => {
    const [x, y] = point(e);
    const i = sites.findIndex(([, a, b]) => Math.hypot(a - x, b - y) < 59);
    if (i !== -1) act(String(i));
  };
  ready(() => say("Your group shares the fire. Your pack stays with you across expeditions."));
  function draw({ world: w, bag: b }) {
    const done = w.fire === 0 || w.tower === 3;
    const turns = 6 - (w.turn % 6);
    $("#day").textContent =
      "Day " +
      (1 + Math.floor(w.turn / 6)) +
      " · " +
      turns +
      (turns === 1 ? " turn" : " turns") +
      " to night";
    $("#fire").textContent = "Fire " + w.fire + "/16   ·   Signals " + w.tower + "/3";
    $("#bag").innerHTML = [
      ["Wood", b.wood],
      ["Rock", b.rock],
      ["Berries", b.berry],
      ["Level", b.level],
      ["Axe", b.axe ? "Equipped" : "None"],
    ]
      .map(([k, v]) => '<div class="row">' + k + "<b>" + v + "</b></div>")
      .join("");
    $("#log").replaceChildren(
      ...w.log.slice(0, 3).map(({ actor, event }) => {
        const line = document.createElement("div");
        line.style.fontSize = "13px";
        line.textContent = (actor === id ? "You" : name(actor)) + " · " + event;
        return line;
      }),
    );
    $("#restart").hidden = !done;
    $("#axe").disabled = done || !!b.axe || !b.wood || !b.rock;
    $("#build").disabled = done || !b.wood || !b.rock || !b.berry;
    $("#stoke").disabled = done || !b.wood;
    c.fillStyle = w.turn % 6 === 5 ? "#235375" : "#358eb0";
    c.fillRect(0, 0, 960, 540);
    for (let i = 0; i < 125; i++)
      box(c, (i * 153) % 950, (i * i * 47) % 540, (i % 5) * 7 + 10, 3, 2, "#a8f9fc88");
    for (const [r, y, tint] of [
      [49, 10, "#72d2d1"],
      [25, 10, "#bd7846"],
      [25, 0, "#ffdc8d"],
      [0, 0, "#8bb958"],
    ]) {
      oval(c, 460, 266 + y, 364 + r, 202 + r, tint);
      oval(c, 249, 266 + y, 145 + r, 132 + r, tint);
      oval(c, 720, 273 + y, 135 + r, 126 + r, tint);
    }
    oval(c, 466, 267, 320, 178, "#a8ce65");
    for (let i = 0; i < 22; i++) {
      const a = i * 0.9;
      pine(c, 455 + 314 * Math.cos(a), 275 + 150 * Math.sin(a), 0.72);
    }
    oval(c, 466, 284, 125, 69, "#e9c57d");
    for (let i = 0; i < 3; i++) {
      const x = 417 + i * 49;
      box(c, x, 195, 7, 65, 2, "#734832");
      box(c, x - 2, 197, 35, 20, 2, i < w.tower ? "#ed5b35" : "#f7efbf", "#583f28");
    }
    oval(c, 472, 300, 52, 20, "#785138");
    for (let i = 0; i < 9; i++)
      oval(c, 472 + 44 * Math.cos(i * 0.7), 299 + 16 * Math.sin(i * 0.7), 10, 8, "#ab9886");
    if (w.fire) {
      oval(c, 472, 281, 28, 20 + w.fire, "#f66432");
      oval(c, 472, 289, 16, 12 + w.fire / 2, "#ffdb49");
    }
    label(c, "CAMP", 470, 340, 14);
    for (const [i, [kind, x, y]] of sites.entries()) {
      const delay = Math.max(0, w.ready[i] - w.turn);
      oval(c, x, y, 45, 31, "#518b48");
      if (kind === "wood") {
        pine(c, x - 14, y + 9, 1.2);
        pine(c, x + 15, y + 14, 0.95);
      }
      if (kind === "rock") {
        for (const [dx, dy] of [
          [-12, 2],
          [3, -11],
          [16, 6],
        ]) {
          oval(c, x + dx, y + dy, 19, 16, "#596477");
          oval(c, x + dx, y + dy - 6, 17, 14, "#a9b6bc");
        }
      }
      if (kind === "berry") {
        oval(c, x, y - 4, 34, 25, "#257651");
        for (let j = 0; j < 7; j++)
          oval(c, x + 22 * Math.cos(j * 2), y - 8 + 14 * Math.sin(j * 2), 6, 6, "#ff6b67");
      }
      box(c, x - 47, y + 21, 94, 29, 12, delay ? "#354949" : "#fff7dd", "#243235");
      label(
        c,
        delay ? "Wait " + delay : i + 1 + " · " + kind,
        x,
        y + 41,
        16,
        delay ? "white" : "#243235",
      );
    }
    if (done) {
      box(c, 212, 211, 536, 118, 16, "#172b36");
      label(c, w.tower === 3 ? "Rescue signal sent!" : "Fire out", 480, 269, 36, "#ffda49");
      label(c, "Your supplies and level carry forward.", 480, 303, 20, "white");
    }
  }
  watch("snapshot", (state) => {
    snap = state;
    draw(state);
  });
}
