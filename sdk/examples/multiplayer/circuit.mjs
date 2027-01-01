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
