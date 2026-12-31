# Flock

[![CI](https://github.com/ideia4it/flock/actions/workflows/ci.yml/badge.svg)](https://github.com/ideia4it/flock/actions/workflows/ci.yml)
![Required line coverage](https://img.shields.io/badge/coverage%20gate-100%25-268657)
[![MIT license](https://img.shields.io/badge/license-MIT-6942d6)](LICENSE)

Flock coordinates OTP children across Elixir nodes using PostgreSQL session advisory locks. It creates no tables. Each node declares the work it can take over.

## Development

Use Elixir 1.18, OTP 27 and an isolated PostgreSQL 18 database. The tests use the local postgres database and user, read PGPORT and PGPASSWORD, and terminate a test session to exercise recovery.

```sh
mix deps.get
mix format --check-formatted
mix compile --warnings-as-errors
mix credo --strict
mix test --cover --warnings-as-errors
mix docs --warnings-as-errors
mix hex.build
```

A lost database session can leave an old process running until it detects the loss. Persist progress and make external operations idempotent. Use a direct connection to one writable primary. Transaction pooling breaks session locks.
