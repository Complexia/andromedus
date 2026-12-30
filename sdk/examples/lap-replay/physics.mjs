// Build this table offline from the course. Each 100 m sector has a maximum
// speed in mm per tick. No meshes, browser APIs or track generation here.
const speedLimit = [620, 510, 700, 400, 640, 570, 490, 650, 530, 600];
const sectorLength = 100_000;
export const course = "circuit-v1";

// One command per 1/120 s tick. A valid replay ends on the first finish tick.
export function replay(inputs) {
  if (typeof inputs !== "string" || inputs.length > 14_400) return null;
  let distance = 0;
  let speed = 0;
  for (let i = 0; i < inputs.length; i++) {
    const command = inputs[i];
    if (command !== "0" && command !== "1" && command !== "2") return null;
    const cap = speedLimit[Math.floor(distance / sectorLength)];
    speed = Math.max(0, Math.min(cap, speed + (command === "1" ? 3 : command === "2" ? -8 : -1)));
    distance += speed;
    if (distance >= speedLimit.length * sectorLength) {
      if (i + 1 !== inputs.length) return null;
      return { course, ticks: i + 1, elapsedMs: Math.round((i + 1) * 1000 / 120) };
    }
  }
  return null;
}
