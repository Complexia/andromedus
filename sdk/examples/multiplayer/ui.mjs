export const $ = (s) => document.querySelector(s);
export const canvas = $("canvas"),
  ctx = canvas.getContext("2d");
export const say = (text) => ($("#message").textContent = text);
export const palette = ["#ffd747", "#ff8a70", "#6fd4ed", "#bea2ff", "#8cdda0"];
export const color = (id) => palette[parseInt(id[0], 16) % palette.length];
export const name = (id) =>
  ["Finch", "Scout", "Pip", "Nova", "Flint", "Rio", "Kit", "Sunny"][parseInt(id[1], 16) % 8] +
  " " +
  id
    .slice(-3)
    .replace(/[^a-z0-9]/gi, "")
    .toUpperCase();
export function ask(title, value = "", max = 80, pattern = ".*") {
  const dialog = $("dialog"),
    input = $("#input");
  $("label").textContent = title;
  input.maxLength = max;
  input.pattern = pattern;
  input.value = value;
  dialog.returnValue = "";
  dialog.showModal();
  input.select();
  return new Promise(
    (resolve) => (dialog.onclose = () => resolve(dialog.returnValue === "ok" ? input.value.trim() : "")),
  );
}
export function point(e) {
  const r = canvas.getBoundingClientRect();
  return [
    Math.max(0, Math.min(960, Math.round(((e.clientX - r.left) * 960) / r.width))),
    Math.max(0, Math.min(540, Math.round(((e.clientY - r.top) * 540) / r.height))),
  ];
}
export function box(c, x, y, w, h, r, fill, stroke) {
  c.beginPath();
  c.roundRect(x, y, w, h, r);
  c.fillStyle = fill;
  c.fill();
  if (stroke) {
    c.strokeStyle = stroke;
    c.lineWidth = 2;
    c.stroke();
  }
}
export function oval(c, x, y, w, h, fill) {
  c.fillStyle = fill;
  c.beginPath();
  c.ellipse(x, y, w, h, 0, 0, 2 * Math.PI);
  c.fill();
}
export function label(c, text, x, y, size = 16, fill = "#18292e", align = "center") {
  c.fillStyle = fill;
  c.font = "bold " + size + "px system-ui";
  c.textAlign = align;
  c.fillText(text, x, y);
}
export function pine(c, x, y, s) {
  c.save();
  c.translate(x, y);
  c.scale(s, s);
  oval(c, 5, 0, 15, 5, "#193e3736");
  box(c, -3, -16, 6, 16, 1, "#895537");
  for (const [top, bottom, w, fill] of [
    [-40, -10, 16, "#17614e"],
    [-47, -20, 13, "#198761"],
    [-52, -30, 10, "#44ac68"],
  ]) {
    c.fillStyle = fill;
    c.beginPath();
    c.moveTo(0, top);
    c.lineTo(w, bottom);
    c.lineTo(-w, bottom);
    c.fill();
    c.fillStyle = "#123e3733";
    c.beginPath();
    c.moveTo(0, top);
    c.lineTo(w, bottom);
    c.lineTo(0, bottom);
    c.fill();
  }
  c.restore();
}
