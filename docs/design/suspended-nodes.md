# Suspended nodes and stale writes

Status: open. Nothing here is implemented. The `suspended owner` tests in `test/cluster_test.exs` simulate the gap and fail until it is closed.

## Why

A VM can freeze while it owns a key. Two things go wrong today:

1. PostgreSQL may keep the frozen session, and its locks, for a long time. If the frozen node is still visible in the cluster, peers keep treating it as the owner even after the lock is free. Nobody takes over.
2. Once somebody takes over, the frozen node can wake up and write before it notices that it lost the key.

## Goals

- A frozen node loses its keys within a known time.
- With the worker connection enabled, no write of an old owner lands after the new owner has started.
- No Flock table, no migration, no check in the worker's code and no extra query per write.

## Not goals

- HTTP calls, messages, other databases and writes through the ordinary Repo pool. These still need idempotency.
- Exactly-once processing.

## Approaches considered

| Approach | Why not |
| --- | --- |
| Generation column checked in each `UPDATE`, as Oban does for its job rows | Needs a column in the user's table. |
| `guard!` query inside each transaction | No table, but one more round trip per transaction (73 to 76% of the throughput), and easy to forget. |
| Document the risk, as HighlanderPG does | Leaves the gap open. This is what Flock does today. |
| **End the old node's connection before starting** | **Preferred**, with exactly one worker connection per node. |

Ceph follows the same order for RBD exclusive locks: blocklist the previous holder, then take the lock.

## Part 1: notice a frozen node

Applies to everyone.

- New option `lease`, default 5,000 ms. The lock session sets `idle_session_timeout` and `transaction_timeout` to it. The second one covers a client that froze halfway through a query. Set only the parameters that the server knows. The discovery listener gets neither.
- Reject a `lease` that leaves no room for one heartbeat interval plus `query_timeout`.
- Each coordinator on a named node holds a presence lock derived from its PID. In each round, a coordinator that sees peers asks PostgreSQL which of those locks are gone. Placement, `Flock.whereis/2` and `Flock.DynamicSupervisor` ignore the nodes behind them.
- Unnamed nodes see no peers and take no presence lock. Their PIDs can be equal across VMs, which made standbys block each other in the prototype.
- Peers on 0.1.0 have no presence lock. Treat them as present, as today.

Cost: one query per round when peers are visible. Trade-off: a node that stalls for longer than the lease loses its keys.

## Part 2: one worker connection

Opt-in.

```elixir
{Flock, repo: MyApp.Repo, worker_connection: MyApp.Writer}
```

Flock starts a second instance of the Repo under that name with a pool of one. Without a Repo it starts a Postgrex connection. The worker selects it once:

```elixir
def init(argument) do
  MyApp.Repo.put_dynamic_repo(MyApp.Writer)
  ...
end
```

### Rules

1. **Session number.** Each lock session picks a fresh random number and holds the lock `alive(number)`. The number changes with every session, so connections of an earlier session never become valid again.
2. **Joining.** The worker connection starts read only. On connect it takes `writer(number)` exclusively, then checks that `alive(number)` is still held, and only then allows writes. If the check fails, it ends itself and retries with backoff.
3. **Only one.** If `writer(number)` is taken, the holder is an earlier connection of this same node. The new connection ends it and tries again.
4. **Cutting.** After taking a key and before starting its worker, the lock session ends every worker connection whose `alive` lock is gone. It repeats until none is left.
5. **Proof.** A dying session releases its locks one by one, so the key can be free while `alive` is still held for an instant. The new owner therefore needs to see each other session waiting for its client at least once after it took the key. Without that proof it does not start.
6. **Releasing.** After a worker stops, make one round trip through the worker connection before unlocking its key. Rule 3 then guarantees that no statement of a killed worker is still running. Workers that stop together share the round trip.

The coordinator never waits for application code. The round trip in rule 6 happens outside it, and each query in rule 4 is bounded by `query_timeout`.

### Failures

| Event | Result |
| --- | --- |
| The owner freezes, also in the middle of a transaction | The lease ends its session. The new owner ends its worker connection, which rolls back an open transaction, and then starts. |
| The frozen node wakes up | Its worker connection is dead and cannot join again. Its coordinator stops the workers and opens a new session. |
| Only the worker connection drops | It reconnects and joins again. A write in progress fails. Ownership does not change. |
| Only the lock session drops | Workers stop, as today. The worker connection joins again with the new number. |
| The proof never arrives | The key stays without an owner and Flock logs why. |

### Requirements and limits

- All nodes of a namespace enable the option and use the same database role, which `pg_terminate_backend` and the proof depend on.
- Direct or session-pooled connections. Transaction pooling does not work.
- One connection serves all coordinated workers of a node, so their writes queue. With 16 workers writing nonstop it reached about 1,800 transactions per second locally and 135 with 1 ms of added delay. Long transactions delay the others.
- A task that outlives its worker can write again after the node opens a new session.
- Two-phase commit is not covered.

## Evidence so far

Throwaway prototypes on PostgreSQL 18, outside this repository:

| Test | Stale writes with the cut | Without it |
| --- | --- | --- |
| Random session kills | 0 of 22,539 writes, 2,081 takeovers | 15,073 of 24,128 |
| Real Flock processes stopped with SIGSTOP, 1 s lease | 0 in 64 suspensions | 17 writes in 12 suspensions |

Takeover took 0.9 to 1.2 s in the last 28 suspensions. These runs used small pools with a shared `writer` lock. The exclusive form in rule 3 was only tried in isolation, and rule 6 was not integrated.

## Tests

The simulations cover the released lock, the takeover by a peer that still sees the owner, and a write after it resumes. The last one writes through an ordinary pool. It has to use the worker connection once that exists. Still missing, in the existing test files and each failing first:

- a node that wakes up cannot write, also when it froze inside a transaction or inside `init`
- a statement blocked on a row lock does not land after its worker was killed and the key moved
- a worker connection without a live session stays read only
- a dropped worker connection recovers without changing owners
- a missing proof keeps the worker stopped and is logged
- invalid `lease` values are rejected

Repeat the random kill run with the final code before the release and keep it outside the fast suite.

## Left to the builder

Module names, how the session number reaches the worker connection, sharing one cut between keys claimed together, merging the user's own `after_connect` and `parameters`, and telemetry names.
