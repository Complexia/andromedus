# Recover a database into an isolated branch

Andromedus 0.14 can schedule SQLite checkpoints and replay subsequent
hosted function commits up to a selected UTC time. A branch is a fresh
local database for inspection, repair planning or a trusted local preview.
Recovery never replaces production data, deploys code or starts a server.

Use a trusted terminal, a permanent project and a current server or admin
key. Set `ANDROMEDUS_PROJECT` and inject `ANDROMEDUS_SECRET_KEY` through
your secret manager. Local development, anonymous sandboxes, temporary
previews, app users and deployment grants cannot enable or download these
backups. A self-hosted installation needs the matching 0.14 Worker.

## Set up a schedule

For a project named `acme`, run the following from a trusted checkout.
The example uses the global hub. Use the same `--hub` for every command
when working on a named shard. Hubs have independent timelines.

```sh
bunx andromedus recovery status --json
bunx andromedus recovery schedule --hours 1 --confirm acme
bunx andromedus recovery status --json
```

Scheduling makes a base immediately. Choose an interval from 1 to 24
hours. Check `schedule.next` (Unix milliseconds) and `schedule.failure`
for delayed or failed backups. Background work stops during suspension.
After resuming, check the latest base and take another checkpoint if needed.

## Preview a migration

```sh
bunx andromedus schema status --json
bunx andromedus schema diff --json
bunx andromedus recovery checkpoint --confirm acme
```

Inspect the target, schema version, warnings and changes before proceeding.
Deploy with the reviewed version as an optimistic concurrency check. While
scheduled, a schema migration saves a pre-change point, and a failed base
capture blocks the migration. Take a new checkpoint after changing the
schema, restoring a snapshot or writing directly with SQL. A checkpoint
without a schedule is a single base without continuous replay.

## Inspect first, then copy

```sh
bunx andromedus recovery plan --at 2026-12-20T15:02:01.000Z --json
bunx andromedus recovery branch --at 2026-12-20T15:02:01.000Z --name inspect --confirm acme
```

Replace the timestamp with a time covered by the schedule. Alternatively use
`--point 42` in place of `--at` to choose an exact retained base from
`recovery status`. Only entries of kind `point` or `migration` are bases.
A plan returns counts, the base, schema version and replayed commit count.
Omitting confirmation on a branch does the same. Without continuous history
the request fails, so you can choose another base instead of silently
recovering to the wrong time.

Use Bun or Node 22.13+ to create a branch. The example creates
`.andromedus/recovery/inspect/dev.db` in a new, Git-ignored directory.
An existing directory is never reused. Inspect the copy locally. For a
trusted preview, review the app code and scrub private data first, disconnect
external integrations and use `andromedus dev --no-env --db
.andromedus/recovery/inspect/dev.db` on loopback. Local identities can be
simulated. Keep the branch private and delete it when the exercise ends.
To bring rows back, plan a reviewed import and verify identity mappings
as described in [the launch guide](launch.md#bring-selected-local-rows).

## Coverage and cost

- Each hub retains six base images and a rolling window of 512 journal
  records. These share the source SQLite database, its storage budget and its
  deletion lifecycle. Keep separate off-site backups for disaster recovery.
- Each base supports up to 5,000 rows per table and 1,500,000 bytes across
  the serialized schema and application tables. A restored branch is subject
  to the same data size limit. File objects, authentication, live documents,
  external databases, jobs, secrets, code and platform tables are excluded.
- Hosted function mutations incur extra row reads and a journal write per
  commit when enabled. The time selector includes commits at that millisecond.
  A commit over 100 changes or 32 KiB of row images, a raw SQL mutation,
  a migration or an in-place snapshot restore creates a replay gap. Recovery
  by exact retained base remains available. A Worker downgrade without
  journaling requires disabling this schedule first. Restart it after upgrade.
- Run `bunx andromedus recovery disable --confirm acme` to stop scheduled
  capture and replay logging. Existing points remain until rotated or the
  project is deleted. The older `snapshot restore` command writes to a live
  database and is separate from this workflow.

## Independent encrypted archives

Generate an independent random 32-byte key in a trusted secret manager,
encode it as 64 hexadecimal characters and inject it as
`ANDROMEDUS_BACKUP_KEY` in the operator process. Keep the key separate
from archives, project credentials and the repository. Retain old keys
for their corresponding archives. Losing the key makes restoration impossible.

Use an exact retained base number from `recovery status`.

```sh
bunx andromedus recovery archive --point 42 --name daily-42 --confirm acme --json
```

The CLI encrypts the schema and rows in memory using AES-256-GCM with a
fresh random nonce. It writes an authenticated file at
`.andromedus/recovery/daily-42/backup.andromedus` and prints the relative
path and metadata. The archive contains private data. It stays on this
machine until you move it into an approved independent storage system.

For scheduled off-site backups, run a trusted operator job outside your app
with a fixed SDK version. Create a checkpoint, read the newest base from its
JSON response, archive that exact point under a unique name, copy only the
encrypted file to a separately secured storage account, and check the copy.
Alert on failed steps or missing recent archives. Test restoration regularly
in a clean trusted directory. The CLI never uploads an archive for you.

With the matching backup key supplied to the process, restore offline
without a project API key or a connection to the original hub.

```sh
bunx andromedus recovery restore --archive .andromedus/recovery/daily-42/backup.andromedus --name drill-42 --confirm acme
```

Install the CLI beforehand to avoid package downloads. Restoration checks
the authentication tag and project slug before creating the new branch.
Inspect the hub, capture time and row counts. A successful drill checks
the backup itself. It does not test application code, sign-in or object files.
