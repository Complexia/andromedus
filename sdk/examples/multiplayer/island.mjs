// Six work turns per day. The island sleeps between moves.
export const sites = [
  ["wood", 219, 193],
  ["berry", 375, 128],
  ["rock", 621, 144],
  ["wood", 756, 222],
  ["berry", 694, 360],
  ["rock", 504, 411],
  ["wood", 327, 374],
  ["rock", 163, 297],
];
export const emptyPack = () => ({ wood: 0, rock: 0, berry: 0, axe: false, level: 1, help: 0 });
export const newIsland = () => ({
  turn: 0,
  fire: 12,
  tower: 0,
  ready: sites.map(() => 0),
  log: [],
  season: 1,
});

export function move(world, bag, action, actor) {
  if (world.fire === 0 || world.tower === 3) {
    if (action !== "restart") return false;
    Object.assign(world, newIsland(), { season: world.season + 1 });
    return true;
  }
  let event;
  if (/^[0-7]$/.test(action)) {
    const i = Number(action);
    if (world.ready[i] > world.turn) return false;
    const item = sites[i][0];
    const yieldCount = item === "wood" && bag.axe ? 2 : 1;
    bag[item] += yieldCount;
    world.ready[i] = world.turn + 4;
    event = "+" + yieldCount + " " + item;
  } else if (action === "stoke" && bag.wood) {
    bag.wood--;
    world.fire = Math.min(16, world.fire + 7);
    bag.help++;
    event = "fed the fire";
  } else if (action === "axe" && !bag.axe && bag.wood && bag.rock) {
    bag.axe = true;
    bag.wood--;
    bag.rock--;
    event = "made an axe";
  } else if (action === "build" && bag.wood && bag.rock && bag.berry) {
    bag.wood--;
    bag.rock--;
    bag.berry--;
    world.tower++;
    bag.help += 2;
    event = "built a signal";
  } else return false;
  bag.level = 1 + Math.floor(bag.help / 3);
  world.turn++;
  world.fire = Math.max(0, world.fire - (world.turn % 6 === 0 ? 3 : 1));
  world.log = [{ actor, event }, ...world.log].slice(0, 4);
  return true;
}
