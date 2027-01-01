// Fixed-point driving model shared by the renderer and the trusted replay.
export const course = "meadow-1";
export const limit = 60 * 90;
export const distance = 120000;
export const pads = [
  [9000, -17],
  [23400, 16],
  [41000, -15],
  [60000, 12],
  [88000, -17],
  [105000, 15],
];
export const gravel = [
  [18100, 0],
  [33000, 11],
  [51900, -8],
  [73100, 5],
  [98000, -6],
];
export const grid = () => ({ at: 0, lane: 0, speed: 0, boost: 0, skid: 0 });

export function advance(car, input) {
  const steer = (input % 3) - 1;
  car.lane = Math.max(-34, Math.min(34, car.lane + steer * 2));
  const accel = input < 3 ? -1 : input < 6 ? 2 : -6;
  const cap = Math.abs(car.lane) > 26 ? 45 : car.skid ? 54 : car.boost ? 205 : 135;
  car.speed = Math.max(0, Math.min(cap, car.speed + accel + (car.boost ? 3 : 0)));
  if (car.boost) car.boost--;
  if (car.skid) car.skid--;
  const hits = ([d, lane]) => car.at < d && car.at + car.speed >= d && Math.abs(car.lane - lane) <= 11;
  if (pads.some(hits)) car.boost = 70;
  if (gravel.some(hits)) {
    car.skid = 42;
    car.boost = 0;
  }
  car.at += car.speed;
}

export function replay(inputs) {
  if (!inputs.length || inputs.length > limit || /[^0-8]/.test(inputs)) return false;
  const car = grid();
  for (let i = 0; i < inputs.length; i++) {
    advance(car, Number(inputs[i]));
    if (car.at >= distance) return i === inputs.length - 1;
  }
  return false;
}

// A frame advances from the last displayed position, never the previous
// packet. This is a forward-only course. A new lap resets the display state.
export function follow(shown, target, received, now) {
  const dt = Math.max(0, now - shown.time);
  shown.time = Math.max(shown.time, now);
  const speed = target.speed * 0.06;
  const age = Math.max(0, now - received);
  const horizon = target.at + speed * Math.min(50, age);
  const desired = horizon - speed * 45;
  const step = speed * dt + (desired - shown.at) * (1 - Math.exp(-dt / 60));
  const next = Math.min(distance, horizon, shown.at + Math.max(0, step));
  shown.at = Math.max(shown.at, next);
  shown.lane += (target.lane - shown.lane) * (1 - Math.exp(-dt / 28));
}

// The course fits in 17 bits. Compare the remaining 15 bits as a wrapping
// lap counter so stale movement cannot reset a rival's progress.
export function acceptPosition(before, next) {
  if (!before) return true;
  if (before.lap === next.lap) return next.at >= before.at;
  return ((next.lap - before.lap) & 0x7fff) < 0x4000;
}
