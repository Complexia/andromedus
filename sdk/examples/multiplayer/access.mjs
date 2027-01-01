export function player(ctx, room) {
  const user = ctx.auth.requireUser();
  if (!/^[a-z0-9-]{1,32}$/.test(room) || user.claims?.room !== room) throw Error("Wrong room");
  return user.id;
}
