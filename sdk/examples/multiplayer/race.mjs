import { sampleStreamValue } from "andromedus";
import { $, canvas, ctx as c, box, oval, label, pine, color, name, say } from "./ui.mjs";
import { grid, advance, limit, distance, pads, gravel, course } from "./circuit.mjs";

function landscape() {
  const bg = document.createElement("canvas");
  bg.width = 960;
  bg.height = 540;
  const g = bg.getContext("2d");
  g.fillStyle = "#9fd56d";
  g.fillRect(0, 0, 960, 540);
  for (let i = 0; i < 540; i += 48) {
    g.fillStyle = "#f7ff8918";
    g.fillRect(0, i, 960, 24);
  }
  for (let i = 0; i < 400; i++) oval(g, (i * 137) % 960, (i * i * 71) % 540, 3, 1.6, "#68ae5f");
  const river = new Path2D("M665 -60 Q430 75 583 192 T541 350 T380 600");
  function stroke(path, width, paint) {
    g.lineWidth = width;
    g.strokeStyle = paint;
    g.stroke(path);
  }
  stroke(river, 71, "#fdde95");
  stroke(river, 57, "#4db8c6");
  stroke(river, 46, "#67d6de");
  const path = document.createElementNS("http://www.w3.org/2000/svg", "path");
  path.setAttribute(
    "d",
    "M305 435 L161 435 C38 435 58 269 197 275 S258 68 405 91 S612 211 724 122 C869 25 966 307 794 307 S684 449 559 449 Z",
  );
  const length = path.getTotalLength(),
    road = new Path2D(path.getAttribute("d"));
  const route = Array.from({ length: 2000 }, (_, i) => {
    const p = path.getPointAtLength((length * i) / 2000),
      q = path.getPointAtLength((length * (i + 1)) / 2000);
    return [p.x, p.y, Math.atan2(q.y - p.y, q.x - p.x)];
  });
  function position(d, lane) {
    const [x, y, a] = route[Math.floor((d * 2000) / distance) % 2000];
    return [x - Math.sin(a) * lane, y + Math.cos(a) * lane, a];
  }
  for (let i = 0; i < 85; i++) {
    const x = (i * 227) % 960,
      y = (i * i * 41) % 580;
    if (
      !route.some(([a, b]) => Math.hypot(x - a, y - 17) < 77) &&
      !(x > 333 && x < 626 && y > 197 && y < 362)
    )
      pine(g, x, y, 0.6 + (i % 8) / 10);
  }
  g.lineJoin = "round";
  g.save();
  g.translate(0, 6);
  stroke(road, 90, "#305a46");
  g.restore();
  stroke(road, 90, "#243e3e");
  stroke(road, 86, "#fff9df");
  g.setLineDash([17, 17]);
  stroke(road, 86, "#f36245");
  g.setLineDash([]);
  stroke(road, 72, "#283044");
  stroke(road, 67, "#485364");
  g.setLineDash([13, 14]);
  stroke(road, 2, "#abb0b6");
  g.setLineDash([]);
  for (let i = 0; i < 8; i++)
    for (let j = 0; j < 2; j++) {
      g.fillStyle = (i + j) % 2 ? "#fffbeb" : "#17202d";
      g.fillRect(296 + j * 9, 399 + i * 9, 9, 9);
    }
  for (const [d, lane] of [...pads, ...gravel]) {
    const [x, y, a] = position(d, lane);
    g.save();
    g.translate(x, y);
    g.rotate(a);
    if (pads.some(([at]) => at === d)) {
      box(g, -15, -9, 30, 18, 4, "#ffde43", "#283044");
      label(g, "❯❯", 0, 5, 13);
    } else {
      oval(g, 0, 0, 16, 9, "#212333");
      oval(g, -9, 4, 10, 6, "#212333");
      oval(g, 0, -4, 9, 1, "#75639a");
    }
    g.restore();
  }
  g.save();
  g.translate(464, 277);
  g.rotate(-0.08);
  box(g, -110, -33, 220, 76, 12, "#244a42");
  box(g, -110, -38, 220, 76, 12, "#fff3c8", "#253439");
  label(g, "MEADOW GP", 0, 2, 30);
  label(g, "★     CIRCUIT  01     ★", 0, 22, 13, "#a44a2c");
  g.restore();
  return { bg, position };
}

export default function race({ id, online, watch, mutate, stream, ready }) {
  $("#toolbar").innerHTML =
    '<button class="primary" id="go">Start lap</button><button data-key="ArrowLeft">← Left</button><button data-key="ArrowRight">Right →</button><button data-key="ArrowDown">Brake ↓</button><span>Auto throttle · steer with A / D</span>';
  $("#panel").innerHTML =
    '<small>Lap time</small><output>0:00.000</output><div class="row"><span id="rivals"></span><span id="speed"></span></div><h2>Best laps</h2><div id="leaders"></div><p>Steer over yellow chevrons for a boost. Avoid oil and the red kerb. Cross the line to verify your time.</p>';
  const { bg, position } = landscape();
  const time = (ticks) =>
    Math.floor(ticks / 3600) + ":" + ((ticks % 3600) / 60).toFixed(3).padStart(6, "0");
  watch("times", (rows) => {
    $("#leaders").innerHTML =
      rows
        .map(
          ({ owner, best }, i) =>
            '<div class="row"><b>' +
            (i + 1) +
            ". " +
            (owner === id ? "You" : name(owner)) +
            '</b><span class="num">' +
            time(best) +
            "</span></div>",
        )
        .join("") || "No finishers yet";
  });
  const keys = new Set(),
    peers = new Map();
  const go = $("#go");
  let car = grid(),
    inputs = "",
    run,
    driving = false,
    clock = 0,
    previous = 0,
    ending = false;
  const wire = stream(20, (samples) => {
    for (const { userId, data } of samples) {
      if (userId === id || data.length !== 6) continue;
      const view = new DataView(data.buffer, data.byteOffset, data.length);
      const at = view.getUint32(0),
        lane = view.getInt8(4);
      if (at > distance || Math.abs(lane) > 34) continue;
      const before = peers.get(userId);
      const to = { at, lane, speed: data[5] };
      peers.set(userId, {
        from: before && before.to.at <= at ? before.to : to,
        to,
        when: performance.now(),
      });
    }
  });
  function send() {
    const msg = new Uint8Array(6),
      v = new DataView(msg.buffer);
    v.setUint32(0, Math.min(distance, car.at));
    v.setInt8(4, car.lane);
    msg[5] = driving ? car.speed : 0;
    wire.send(msg);
  }
  // A background tab can stop painting while another player is driving.
  setInterval(() => {
    if (online() && (document.hidden || !driving)) send();
  }, 900);
  ready(() => {
    send();
    if (!driving && !ending) say("Start a lap or invite a second driver.");
  });
  go.onclick = async () => {
    if (!online()) return say("Reconnect to start a verified lap.");
    go.disabled = true;
    try {
      const start = await mutate("start", {});
      if (start.course !== course) throw Error("Course updated. Reload the game.");
      run = start.run;
      car = grid();
      inputs = "";
      driving = true;
      clock = performance.now();
      say("Lap in progress · your car runs locally.");
    } catch (e) {
      go.disabled = false;
      say(e.message);
    }
  };
  async function finish() {
    driving = false;
    ending = true;
    send();
    if (car.at >= distance) {
      const op = crypto.randomUUID();
      const submit = async () => {
        go.disabled = true;
        try {
          if (!online()) throw Error();
          const accepted = await mutate("finish", { run, inputs }, op);
          say(accepted ? "Lap verified · " + time(inputs.length) : "This run was replaced or rejected.");
        } catch {
          say("Finish pending. Reconnect and retry to save your lap.");
          go.disabled = false;
          go.textContent = "Retry finish";
          go.onclick = submit;
          return;
        }
        reset();
      };
      await submit();
    } else {
      say("Time limit reached.");
      reset();
    }
  }
  const startLap = go.onclick;
  function reset() {
    ending = false;
    go.disabled = false;
    go.textContent = "Race again";
    go.onclick = startLap;
  }
  for (const button of document.querySelectorAll("[data-key]")) {
    button.onpointerdown = (e) => {
      button.setPointerCapture(e.pointerId);
      keys.add(button.dataset.key);
    };
    button.onlostpointercapture = () => keys.delete(button.dataset.key);
  }
  window.onkeydown = (e) => {
    if ($("dialog").open) return;
    if (["ArrowLeft", "ArrowRight", "ArrowDown", "KeyA", "KeyD", "KeyS"].includes(e.code)) {
      e.preventDefault();
      keys.add(e.code);
    }
  };
  window.onkeyup = (e) => keys.delete(e.code);
  window.onblur = () => keys.clear();
  function draw(uid, at, lane) {
    const [x, y, angle] = position(at, lane);
    c.save();
    c.translate(x, y);
    c.rotate(angle);
    if (uid === id && car.boost) box(c, -33, -5, 22, 10, 5, "#ffb431");
    for (const a of [-12, 6]) for (const b of [-11, 5]) box(c, a, b, 9, 6, 2, "#122232");
    box(c, -15, -8, 31, 16, 5, color(uid), "#172737");
    box(c, -6, -6, 11, 12, 3, "#28394a");
    box(c, 10, -6, 3, 12, 1, "#fff8dc");
    box(c, -15, -8, 4, 16, 1, "#e75b3f");
    c.restore();
    const own = uid === id,
      w = own ? 54 : 98;
    box(c, x - w / 2, y - 44, w, 23, 8, own ? "#18292e" : color(uid));
    label(c, own ? "YOU" : name(uid), x, y - 28, 13, own ? "white" : "#18292e");
  }
  function paint(now) {
    // Predict locally at fixed 60 Hz. Never simulate a hidden tab's backlog.
    if (driving) {
      clock = Math.max(clock, now - 100);
      while (clock + 1000 / 60 <= now) {
        const key = (a, b) => Number(keys.has(a) || keys.has(b));
        const input =
          (key("ArrowDown", "KeyS") ? 7 : 4) + key("ArrowRight", "KeyD") - key("ArrowLeft", "KeyA");
        advance(car, input);
        inputs += input;
        clock += 1000 / 60;
        if (car.at >= distance || inputs.length >= limit) {
          finish();
          break;
        }
      }
    }
    if (driving && now - previous >= 49) {
      send();
      previous = now;
    }
    c.drawImage(bg, 0, 0);
    for (const [uid, { from, to, when }] of peers) {
      if (now - when > 2600) {
        peers.delete(uid);
        continue;
      }
      // Render one send interval behind. Bridge at most one additional
      // missing interval, and never project a parked car or cross the line.
      const mix = (k) =>
        sampleStreamValue({ timeMs: when, value: from[k] }, { timeMs: when + 50, value: to[k] }, now);
      const lead = (Math.min(50, Math.max(0, now - when - 50)) * to.speed * 60) / 1000;
      const parked =
        !driving && !to.speed && (car.at === 0 || car.at >= distance) && to.at % distance === 0;
      draw(uid, parked ? distance - 2500 : Math.min(distance, mix("at") + lead), mix("lane"));
    }
    draw(id, car.at, car.lane);
    $("output").textContent = time(inputs.length);
    $("#speed").textContent = driving
      ? car.skid
        ? "Oil!"
        : car.boost
          ? "Boost!"
          : car.speed + " km/h"
      : "";
    $("#rivals").textContent = peers.size + 1 + " on track";
    if (driving || [...peers.values()].some((p) => p.to.speed && now - p.when < 150)) {
      requestAnimationFrame(paint);
    } else {
      setTimeout(() => requestAnimationFrame(paint), 80);
    }
  }
  requestAnimationFrame(paint);
}
