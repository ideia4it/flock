<p align="center"><img src="assets/flock.png" width="152" alt="Flock origami bird"></p>

# Flock

[![CI](https://github.com/ideia4it/flock/actions/workflows/ci.yml/badge.svg)](https://github.com/ideia4it/flock/actions/workflows/ci.yml)
![Required line coverage](https://img.shields.io/badge/coverage%20gate-100%25-268657)
![Credo](https://img.shields.io/badge/Credo-strict-6942d6)
[![MIT license](https://img.shields.io/badge/license-MIT-6942d6)](https://github.com/ideia4it/flock/blob/main/LICENSE)

Run a scheduler on one Elixir node, or distribute a worker per account across several nodes. Flock uses PostgreSQL session advisory locks to coordinate starts. Your workers keep their ordinary OTP child specs. Flock creates no tables.

**Pre-release.** The library can restart a process on another node. Its memory stays behind. Persist any progress you need to recover and make external effects idempotent.

## Try it locally

Use Elixir 1.18, OTP 27 and an isolated PostgreSQL database. From a checkout, set the usual Postgrex environment variables, including `PGPASSWORD` if required.

```sh
export PGHOST=127.0.0.1 PGUSER=postgres PGDATABASE=postgres
mix deps.get
mix run examples/counter.exs
```

The example increments a per-account counter from 0 to 1 and a singleton from 10 to 11. It requests the account twice and checks that both requests return the same PID. Then it removes the account and drains the instance.

To use the checkout from another Mix project before the Hex release, add `{:flock, path: "../flock"}` to its dependencies.

## Declare a singleton

Put Flock before the declarations in your application's supervision tree. Run the same tree on each eligible node.

```elixir
children = [
  {Flock, namespace: "billing", connection: [database: "billing"]},
  Flock.singleton(MyApp.Scheduler, key: :scheduler),
  {Flock.DynamicSupervisor, name: MyApp.Accounts}
]

Supervisor.start_link(children, strategy: :one_for_one)
```

Use a unique namespace per application and environment. All participants must reach the same writable database. Use a direct connection or a session pool. Transaction pooling breaks ownership. Budget one database connection per coordinator and a second connection when peer discovery is enabled.

## Start a worker on demand

```elixir
alias Flock.DynamicSupervisor, as: Pool

key = {:account, 42}
{:ok, pid} = Pool.ensure_child(MyApp.Accounts, {MyApp.Account, 42}, key: key)
{:ok, ^pid} = Pool.ensure_child(MyApp.Accounts, {MyApp.Account, 42}, key: key)
GenServer.call(Flock.via(key), :balance)
```

Use stable keys and the same child spec for each key. Flock registers the PID after startup. Use `Flock.via/1` on the caller side. Leave the worker unnamed. A lookup can return a stale PID during a handoff.

Dynamic declarations reach currently visible pools. Redeclare desired keys from your application when peers join or recover. To retire an account, remove it from that source first and call `Pool.terminate_child(MyApp.Accounts, key)`.

## What happens during a deploy?

```mermaid
sequenceDiagram
    participant A as Old node
    participant P as PostgreSQL
    participant B as New node
    A->>P: Hold session lock for account 42
    B->>B: Declare account 42
    Note over A,B: Healthy worker stays on A
    A->>A: Drain and stop the worker
    A->>P: Close session
    B->>P: Try the lock
    P-->>B: Granted
    B->>B: Start a new worker and load saved progress
```

Call `Flock.drain/0` before shutting down the old node. Pause intake first. Draining closes admission and requests OTP shutdown of local workers. A single worker may be unavailable briefly during handoff. A sudden loss of the database session can allow a new owner to start before the old worker notices. See [How ownership works](docs/architecture.md) for the failure model.

## Explore and verify

- [Architecture, configuration and shutdown](docs/architecture.md)
- [Test journeys and known limits](docs/test-journeys.md)
- [Performance measurements and load testing](docs/performance.md)

Tests use a disposable local database named `postgres`, user `postgres`, and the port and password from `PGPORT` and `PGPASSWORD`. They start a second BEAM VM and terminate a test backend. Keep them away from production.

```sh
mix format --check-formatted
mix compile --warnings-as-errors
mix credo --strict
mix test --cover --warnings-as-errors
mix docs --warnings-as-errors
mix hex.build
```

The coverage gate applies to executable library lines. The fault-injection guide describes additional scenarios beyond the automated suite.

Released under the MIT license.
