# Launch a private Andromedus app

Andromedus 0.13 separates local development, owner authorization and app sign-in.
No account is required to create, run or verify the app locally. A Durango account
owns the hosted project. App users sign in with their own app identities.

## First deployment

Run these commands from a trusted, installed private starter. Stop after the
plan unless the owner has requested publishing.

```sh
bunx andromedus --version
bunx andromedus launch --plan --json
bunx andromedus production-check
bunx andromedus launch
```

The plan reads configuration without building or uploading. The launch runs
local tests, codegen checks, a functions bundle and a static frontend build.
On a machine signed in to a compatible Durango Code CLI with hosting write
access, `launch` uses that account to create the new project immediately.
Protected projects start with owner-only access. A public guest launch allows
guests. Check the plan before running either launch command. The offline
plan's `approvalRequired` means the checkout needs a grant, which Code can
supply automatically. Set `ANDROMEDUS_NO_DURANGO=1` for browser approval.

Without a compatible sign-in or when accounts differ, the owner enters
the CLI code under `https://andromedus.dev/launch/`, reviews the requested
access and approves the project. Use `--device` to print
the URL without opening a browser. Approval expires after ten minutes. When using
`--json`, the URL and code appear on stderr and the final result goes to stdout.

The CLI saves a scoped grant in macOS Keychain, Linux Secret Service
(`secret-tool`), or Windows DPAPI. A local project ID and slug link this checkout
to that grant under `.andromedus/`. Keep the directory ignored. Launch pairs a
static frontend and backend, checks the release and requests the owner invitation.
The app starts with a new database. The CLI leaves local data and function secrets
on this machine. Treat project code, tests and build plugins as trusted.

## Access and invitations

Generated private apps already declare `auth: "managed"` and `deployApp: true`.
Email sign-in is the default. Add **Continue with Durango** with
`launch --auth durango` or include `"durango"` in the providers list below.
Users confirm their email address the first time they connect. They keep their
app-specific identity. This option is separate from the CLI's developer login.

Request managed Google as well with
`launch --auth google` or use this equivalent configuration in `andromedus.json`.

```json
{
  "access": "private",
  "auth": { "providers": ["email", "google"], "guests": false },
  "hosting": { "enabled": true }
}
```

The approval screen lets the owner choose who can join. Use the returned
`handoffUrl` to manage the project. Invite app users and check roles in Users.
Organization and administrator apps must enforce membership in every handler.
An existing `APP_MEMBERSHIPS` server map overrides token grants. Config changes
alone cannot secure shared data. A public guest demo must declare public access
and guest auth. Never use that mode for personal records.

For a separate managed test deployment of a private starter use
`andromedus preview --private --ttl-hours 24`. The lifetime is 1–168 hours.
Use `verify --private` to check it, `deploy --private` to update it and
`logout --private` to forget the grant. Logging out leaves the preview in
place until expiry. The owner approves access to the private backend.
Anyone with the URL can download the static files. Keep secrets out of the build.

To permanently remove this preview and its data before expiry, run
`andromedus preview delete --private` in the original checkout. The owner
can allow this during preview approval. For older grants, use **Kill preview**
in [Console → Previews](https://andromedus.dev/console/previews).

For a [public guest preview](../sdk/README.md#manage-a-preview-link), run
`andromedus preview --branch demo` with synthetic data. A saved login provides
an account allowance. Guest access and the 72-hour expiry still apply.

## Verify and update

```sh
bunx andromedus whoami
bunx andromedus inspect --production --json
bunx andromedus verify --production --json
bunx andromedus costs
bunx andromedus releases
```

Check the exit code, `ok`, each entry in `checks` and the outstanding `pending`
list. Verification checks the active frontend, backend, schema and configured
sign-in methods. For a protected starter it also checks anonymous access to
`tasks:list`. Use two real accounts to test login, isolation, direct-ID edits,
live updates, sign-out and storage permissions. Costs show plan and allowance.
Review actual use in billing before accepting more traffic.

Use `andromedus deploy` in a linked checkout for approved updates. The link
is specific to this directory. To deploy from another checkout, use
`andromedus link <project-slug>` with fresh owner approval. If deployment is
interrupted, check `releases` and `verify --production` before retrying.
For a compatible pair with `canRollback: true`, run
`andromedus rollback --confirm <active-backend-release-uuid>`, then verify
again. A rollback preserves database contents. Maintain separate backups.

## Grants and automation

- `login` and `whoami` identify a developer. Publishing requires a project
  grant. `logout` revokes local grants for this directory and the account
  login. `logout --production` leaves other grants intact.
- For remote setup, run `launch --approval-only --device --json`. This can
  create the project and return `approved` without publishing. Only if it
  returns `pending`, give the owner the verification URL and code and poll
  `launch --status --json` every three seconds. Once approved, explicitly run
  `deploy --production` to publish.
- Developer grants expire after seven days or at preview expiry, whichever
  comes first. To renew, sign out and link again. Revoke lost grants on the
  owner’s management page.
- For a trusted CI job, issue a separate project grant from the owner’s page
  after the first release. Store it as `ANDROMEDUS_DEPLOY_TOKEN` in the CI
  secret manager and inject it only for `andromedus deploy --production --json`.
  Rotate within 30 days. Keep it away from untrusted branches and pull requests.
  A deploy grant can replace application code. Treat it as sensitive even
  though it cannot directly read customer records, export data or manage users.
- [MCP production tools](../sdk/MCP.md#production-tools) are off by default.

## Bring selected local rows

Export only data the owner intends to keep. In an ignored directory prepare
a small export of scoped private or organization rows and an explicit mapping
from every local identity to its verified hosted ID. Inspect missing mappings
before creating the file.

```sh
bunx andromedus migrate --from .andromedus/export.json --tables tasks --dry-run
bunx andromedus migrate --from .andromedus/export.json --tables tasks \
  --map .andromedus/users.json --project my-project --out .andromedus/import.json
```

The CLI prepares an import locally and never uploads it. Review the file,
back up the destination and have the signed-in owner import it on the handoff
page. Keep identity mappings, exports and import files private. Test isolation
again after importing.

Use a flat JSON mapping like `{"user:alice":"amu_…","organization:local":"team1"}`.
Copy complete user IDs from Users after those members have signed in. The
destination checks accepted, verified members and their organization IDs.
The importer supports flat starter rows with `_id` and `scopeId`, up to 50 rows
and 24 KiB of selected data, subject to a 32 KiB transaction limit. It preserves
row IDs and maps standard identity fields such as `createdBy` and `approvedBy`.
Review custom columns, references and free text for sensitive data yourself.
The handoff page takes a recovery snapshot before inserting. Duplicate IDs stop
the batch. Check Data before retrying after an interrupted connection.

## Deployment access, budgets and domains

Find the owner page again from API Keys → Manage CLI and CI deployment access.
An owner can revoke individual grants there, estimate a workload or set a
project usage cap. The estimate counts requests, hub requests, calls and reads.
Check Billing for actual shared usage, prepaid limits and storage costs.

To connect a frontend you already host, configure its DNS routing and TLS at
your hosting provider. Add the project-specific TXT record shown under
Connect your own frontend domain and verify it there. Only that exact HTTPS
origin is added for sign-in and API requests. This does not move the hosted
app or provision a certificate. Remove unused origins before releasing domains.
The bundled frontend at the default URL uses same-origin sign-in.

Static files including the login screen are publicly readable. Check permissions
inside every handler, and authenticate incoming webhook requests separately.

