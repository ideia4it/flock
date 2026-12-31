# Working on Flock

Keep code, comments, documentation, test names and commit messages in English.

## Clean code

- Define one module per file, including tests, helpers, examples and custom Credo checks. Put nested modules in their own files.
- Name variables and functions after their role. Use `state`, `session`, `lock_id` and `worker` instead of `s`, `sess`, `l` and `w`. Use established OTP terms such as `pid` where they describe the value precisely.
- Keep functions focused. Make ownership, failure handling and shutdown order explicit. Comment on the reason for an invariant when the code alone cannot explain it.
- Keep public APIs small. Update the relevant examples and guides when behavior or resource requirements change.

## SQL and session ownership

- Expose named operations from `Flock.Session`. Keep SQL private and static. Never expose a generic query operation or accept SQL through a process message.
- Bind all dynamic values with Postgrex placeholders and a separate parameter list, including lock IDs, notification channels and payloads. Never interpolate or concatenate values into SQL. Apply the same rules to test and example queries.
- PostgreSQL treats a LISTEN channel as an identifier. Accept only generated names matching `^flock_[0-9a-f]{16}$` with a strict end-of-string check. Use `Postgrex.Notifications.listen/3` for identifier quoting.
- Keep all lock operations on one dedicated backend per coordinator. Disable transparent reconnection and replacement. Use a separate listener only when discovery is enabled.
- On connection loss or an ambiguous reply, close admission and stop affected workers before recovery. During a planned drain, stop workers before releasing their locks and prevent local restarts.

## Tests and coverage

- Implement tests with every behavior change. For a bug fix, reproduce the failure first and keep the regression test. Assert observable behavior, including the absence of duplicate starts or restarts when relevant.
- Exercise success, failure and recovery paths. Use an isolated PostgreSQL 18 database for session and locking tests. Use real BEAM peers for cluster behavior. Never run fault injection against a shared database.
- Cover relevant transitions such as node joins and exits, worker crashes, drain, backend or listener loss, timeouts and takeover. For SQL changes, verify literal round trips with quotes and reject invalid identifiers.
- Synchronize with messages, monitors and bounded assertions. Avoid sleeps. Target under one second per test. Investigate slow tests and retain the two-second ExUnit timeout. Keep stress benchmarks separate from the fast suite.
- Maintain 100% executable line coverage across the library. Do not lower the threshold, exclude code or add assertions that only exercise lines without checking outcomes.

## Lint and verification

Use `if` with an explicit condition instead of `unless`. CI uses the Elixir 1.18 formatter migration check to catch deprecated syntax.

Enforce static source conventions through Credo. The one-module-per-file check belongs in Credo. Reserve ExUnit for behavior. Fix warnings and findings at their source without disabling checks.

Run the following from the repository root before submitting changes. Set PGPORT and PGPASSWORD for the isolated local test database if needed.

```sh
mix deps.get --check-locked
mix format --migrate --check-formatted
mix compile --warnings-as-errors
mix credo --strict
mix test --cover --warnings-as-errors
```

When the documentation and examples are present, also run `mix docs --warnings-as-errors`, `mix hex.build` and `mix run examples/counter.exs`. Point the example at the same isolated database using PGHOST, PGPORT, PGUSER, PGPASSWORD and PGDATABASE. Report any checks you could not complete.
