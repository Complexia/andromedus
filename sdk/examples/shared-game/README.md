# Lantern Relay

Light all nine lanterns. Each tap flips one lantern and its neighbours. Open
the game on two hosts with the same account and watch both boards change.
The game uses one Andromedus project and one browser build. Metaloot can
provide single sign-on while the game keeps its own accounts. No Metaloot
game SDK is needed.

## Try the backend without an account

Copy this directory to a new project. Use Bun for dependencies and Node
22.13+ for the test. The test starts an in-memory backend on loopback and
creates two sessions for one player and another session for a different player.

```sh
bun install
bun run test
bunx andromedus deploy --backend --dry-run
```

The server derives ownership from the verified user. Moves carry the board
revision they saw, so a stale tap cannot silently undo a move on another
device. Guests cannot read or update a board. The local check exercises the
WebSocket subscription, winning moves, stale resets and account isolation.

## Configure a shared project

1. Create a fresh [Andromedus project](https://andromedus.dev). Use managed
   authentication, enable a registered sign-in method such as Google and
   allow signup for your test accounts. A guest account cannot follow you
   between sites.
2. Pick a unique game slug in `metaloot.json`. With a Metaloot CLI that
   supports `origin`, run `bunx @metaloot/cli origin --slug YOUR-GAME-SLUG`.
   If the portal has no dedicated game hosts, use the standalone build until
   the portal supports direct connections.
3. Add the returned game origin and your standalone site's exact HTTPS
   origin to the Andromedus project's allowed origins. If the standalone host
   assigns a URL on first deploy, add it before signing in. Avoid wildcards.
4. Add this property to the top level of `metaloot.json`, replacing both values.
   The game slug and project slug may differ.

```json
{
  "andromedus": {
    "project": "YOUR-PROJECT-SLUG",
    "publishableKey": "YOUR-PUBLISHABLE-KEY"
  }
}
```

5. Run `bun run build`. Only the public project slug and publishable key
   are embedded. The frontend explicitly uses Andromedus managed auth at
   `https://andromedus.dev` on both hosts. The Worker serves static assets.
6. To publish the backend, set `ANDROMEDUS_PROJECT` to that project slug
   and inject `ANDROMEDUS_SECRET_KEY` through a trusted server-side shell.
   Run `bunx andromedus deploy --backend` once from this directory.
   This replaces the target project's schema and functions. Never put a
   server key in a build, manifest or committed file.

## Publish either frontend or both

Both paths publish publicly. Use them only when ready to release.

- **Durango Cloud** — Commit the project, including the public configuration
  and `orion.runtime.json`, in a standalone Durango Cloud repository.
  Run `durango-code deploy --no-env-sync --json` from that project.
  The build emits the Worker under `dist/worker` and assets under `dist/client`.
- **Metaloot** — Keep the same `metaloot.json`. Run
  `bunx @metaloot/cli doctor --json` to inspect the browser build locally.
  Use `bunx @metaloot/cli login` and `bunx @metaloot/cli deploy` to publish
  just `dist/client`. Use a CLI and portal supporting verified Andromedus
  origins. See the [Metaloot setup guide](https://metaloot.app/docs#andromedus).

## Optional single sign-on

Use a version of `andromedus` with trusted app support in the browser build.
In the game's **Authentication → Trusted apps** settings, choose **Trust
Metaloot** for the dedicated HTTPS origin printed by `metaloot origin`.
Choose **Save auth & CORS**. Rebuild and republish if upgrading an older SDK.

Open the game on Metaloot as a signed-in player with a regular personal
account. The board should open automatically. The game still offers its own
sign-in methods when single sign-on is unavailable. Open the standalone site
and sign in with the same verified address. Tap a corner on one host.
The other should show the same three lit lanterns without a refresh.
Reload, then sign in as another player and check for an independent board.
To solve a fresh board in five moves, light all four corners and the centre.
