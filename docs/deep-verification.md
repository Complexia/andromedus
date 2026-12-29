# Verify a private starter with two test users

From a trusted checkout of the deployed [private app](launch.md), run one of
these commands with Andromedus 0.14 or later and a runtime with WebSocket support.

```sh
bunx andromedus verify --production --deep --json
bunx andromedus verify --private --deep --json
```

Choose `--production` for a linked production project or `--private` for an
existing private preview. Both run ordinary smoke checks against that target.
Adding `--deep` requests a **new, isolated, one-hour hosted preview** for
authenticated tests. Approve the device code and the test users in your
browser. Add `--device` to print the approval URL without opening it. This
uses a preview slot and can consume plan quota. Without `--deep`, verification
never requests this extra deployment.

The CLI runs the local preflight and build, then deploys the checkout to the
new preview. It leaves the linked release, users and records alone. The new
project has an empty database, invite-only email sign-in and two temporary
members. The CLI does not transfer application secrets or local rows. Use
trusted build scripts and review custom handlers for external side effects.

## What a passing run proves

- The selected release pair stayed active. The preview served its own paired
  frontend and the same backend bundle, verified by SHA-256. Frontend files
  and deployment settings can differ between projects.
- Two distinct members signed up using single-use codes delivered to synthetic
  inboxes and obtained sessions through the hosted auth endpoint.
- In the same room, one member could create and read a task. The other saw no
  task and could neither toggle nor delete it. An independent subscriber saw
  the change after renewing its credentials on the active WebSocket.
- The platform rejected an unsigned private file read. A temporary server key
  in the test project could read the bytes back.
- The run removed the task and file, revoked the temporary key, checked that
  signed-out cookies no longer worked and revoked its deployment grant.
  The test project expires after one hour, including on interrupted runs.

## Reading the result

Top-level `checks` and `pending` refer to the selected target. Keep the real
sign-in, permission, storage and realtime checks on your launch checklist.
`deep.checks` covers only the isolated preview. `deep.pending` lists remaining
gaps such as email delivery, Google OAuth and custom file authorization.
Test these through your own UI with consenting test accounts. The probe does
not read anyone's mailbox or check browser rendering.

A nonzero exit means verification was incomplete or a check failed. Inspect
`deep.failedAt` and the individual checks. For `matching_bundle`, retry from
the exact deployed checkout with the same pinned dependencies. For
`private_starter`, confirm that the active backend provides the starter's
`tasks:list`, `tasks:create`, `tasks:toggle` and `tasks:remove` contract.
For other schemas, organization roles or admin workflows, use ordinary
verification plus application-specific authorization tests. The CLI never
guesses which custom mutations are safe to call.
