# Contributing

Use Bun 1.3.3 and Node 22.13 or newer. From a clean clone run
`bash scripts/check.sh`. This builds both packages, runs the unit tests,
bundles the Worker, installs a packed SDK in a temporary consumer and
exercises local Workers. No cloud account is required.

For both database tests, start a disposable PostgreSQL instance. The tests
create and drop tables. Use a dedicated empty database on loopback only.

```sh
export TEST_PG_URL=postgres://postgres@127.0.0.1:5432/andromedus_test
ANDROMEDUS_TEST_DATABASE_URL="$TEST_PG_URL" bash scripts/check.sh
```

Include a minimal reproduction and a regression test with fixes. Explain
any compatibility or migration requirements. Keep credentials and customer
data out of examples, logs and issues. Report problems through
[GitHub issues](https://github.com/Complexia/andromedus/issues).
Changes are integrated upstream and mirrored here.
