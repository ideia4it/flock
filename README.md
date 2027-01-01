<p align="center"><img src="assets/flock.png" width="152" alt="Flock origami bird"></p>

# Flock

[![Hex version](https://img.shields.io/hexpm/v/flock_otp.svg)](https://hex.pm/packages/flock_otp)
[![HexDocs](https://img.shields.io/badge/HexDocs-documentation-6942d6)](https://hexdocs.pm/flock_otp/)
[![CI](https://github.com/ideia4it/flock/actions/workflows/ci.yml/badge.svg)](https://github.com/ideia4it/flock/actions/workflows/ci.yml)
![Required line coverage](https://img.shields.io/badge/coverage%20gate-100%25-268657)
![Credo](https://img.shields.io/badge/Credo-strict-6942d6)
[![MIT license](https://img.shields.io/badge/license-MIT-6942d6)](https://github.com/ideia4it/flock/blob/main/LICENSE)

Run a scheduler on one Elixir node, or distribute a worker per account across several nodes. Flock uses PostgreSQL session advisory locks to coordinate starts. Your workers keep their ordinary OTP child specs. Flock creates no tables.

**Recovery.** Flock can restart a process on another node. By default, the new process starts with fresh state. Persist any progress you need to recover and make external effects idempotent.

## Get started with one recovery worker

Add Flock to your dependencies in `mix.exs` and run `mix deps.get`.

```elixir
{:flock_otp, "~> 0.1.1"}
```

For an application with an existing Repo, add two entries after the Repo in your supervision tree. Start the same tree on each eligible node.

```elixir
children = [
  MyApp.Repo,
  {Flock, repo: MyApp.Repo},
  Flock.singleton(MyApp.Recovery)
]

Supervisor.start_link(children, strategy: :one_for_one)
```

That is the complete Flock setup for a singleton. Use an ordinary, unnamed, long-lived OTP worker. By default its child spec ID is the lookup key. Call `Flock.whereis(MyApp.Recovery)` to find the visible owner. While the worker is starting or changing hands, lookup can return `nil`.

The namespace defaults to the Repo module. Keep any existing explicit namespace during upgrades to preserve lock identities. Without a Repo, replace the Flock entry with `{Flock, namespace: "billing", connection: [database: "billing"]}`. Use the same writable database and namespace across replicas. Transaction pooling breaks session locks. Budget one connection per coordinator plus one when peer discovery is enabled.

## Choose by use case

| Goal | Declaration |
| --- | --- |
| [One recovery loop or scheduler](docs/use-cases.md#one-recovery-loop-per-cluster) | `Flock.singleton(MyApp.Recovery)` |
| [Distribute a fixed set of consumers](docs/use-cases.md#a-fixed-set-of-partition-consumers) | One `Flock.singleton({MyApp.Consumer, partition}, key: {:partition, partition})` per partition |
| [Create a worker when an account becomes active](docs/use-cases.md#one-worker-per-active-account) | Add `Flock.distributed(MyApp.Account)` |

For the account case, call this after the named supervisor has started:

```elixir
{:ok, pid} = Flock.start_child(MyApp.Account, 42)
```

The application must replay dynamic declarations after joins and restarts. The [use cases guide](docs/use-cases.md) covers retries, removal and recovery for each pattern.

## Spread heavy workers across nodes

```elixir
children = [
  MyApp.Repo,
  {Flock, repo: MyApp.Repo},
  Flock.singleton(MyApp.VideoProcessor, anti_affinity: :heavy, weight: 10),
  Flock.singleton(MyApp.ReportGenerator, anti_affinity: :heavy, weight: 5),
  Flock.distributed(MyApp.Encoder, anti_affinity: :heavy)
]
```

With one node, all workers can run. With more nodes, Flock prefers fewer workers from the same group, then less total weight. Healthy owners stay in place by default. Opt into `rebalance: :active` only for workers that can restart safely. See [placement and recovery](docs/use-cases.md#spread-compute-intensive-workers).

## Preserve progress across restarts

Use `handoff: true` and implement `Flock.Handoff` for planned moves. Add an application-owned checkpoint adapter for recovery after unexpected failures. See [State handoff and checkpoints](docs/handoff.md) for the four callback reasons, versioning and failure behavior.

## Try it locally

Use Elixir 1.18, OTP 27 and an isolated PostgreSQL database. From a checkout, set the usual Postgrex environment variables, including `PGPASSWORD` if required.

```sh
export PGHOST=127.0.0.1 PGUSER=postgres PGDATABASE=postgres
mix deps.get
mix run examples/counter.exs
```

The example increments a per-account counter from 0 to 1 and a singleton from 10 to 11. It requests the account twice and checks that both requests return the same PID. Then it removes the account and drains the instance.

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

- Flock logo in [PNG](assets/flock.png) and [SVG](assets/flock.svg)

- [Telemetry events and live cluster snapshots](docs/telemetry.md)

- [Architecture, configuration and shutdown](docs/architecture.md)
- [Test journeys and known limits](docs/test-journeys.md)
- [Performance measurements and load testing](docs/performance.md)

Tests use a disposable local database named `postgres`, user `postgres`, and the port and password from `PGPORT` and `PGPASSWORD`. They start a second BEAM VM and terminate a test backend. Keep them away from production.

```sh
mix format --migrate --check-formatted
mix compile --warnings-as-errors
mix credo --strict
mix test --cover --warnings-as-errors
mix docs --warnings-as-errors
mix hex.build
```

The coverage gate applies to executable library lines. The fault-injection guide describes additional scenarios beyond the automated suite.

Released under the MIT license.
