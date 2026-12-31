# How ownership works

A declaration says which process an application wants. A session lock decides who may start it. A registry entry tells callers where the process was last seen. These three facts can change at different times.

```mermaid
flowchart TD
  S[Application supervisor] --> D[Singleton declaration or dynamic pool]
  S --> F[Flock supervisor]
  F --> C[Coordinator]
  D -->|desired keys| C
  C -->|try lock| P[(PostgreSQL primary)]
  C -->|start after grant| L[Local DynamicSupervisor]
  L --> W[OTP worker]
  C -->|publish PID| G[Distributed pg group]
  U[Caller] -->|look up key| G
  U -->|call PID| W
```

## One key from start to finish

1. The coordinator hashes the namespace and key into a signed 64-bit advisory lock ID. Use strings, atoms, integers or tuples of stable values. Avoid PIDs, references and functions in keys. The ID space is finite. Collisions can block unrelated keys.
2. By default a healthy visible worker keeps its place. For new keys, rendezvous hashing breaks ties after group count and weight. Other candidates defer one reconciliation round. The first session granted the lock wins. A custom balancer implements `Flock.Balancer`.
3. The coordinator starts the child under a local OTP DynamicSupervisor. It monitors the PID and publishes it through Erlang's process groups. The worker is temporary in that supervisor. Flock retries the declaration after the PID exits, including after a normal exit. Use long-lived processes here. A completed one-shot task would run again.
4. Removing a local declaration stops its child before unlocking. A failed start releases the lock. Another eligible declaration can win the next attempt.

A namespace shares one key space across singleton declarations and dynamic pools. The coordinator serializes starts and stops. Keep init and terminate short, give children finite shutdown timeouts and avoid synchronous calls back into the coordinator from either callback.

## Placement decisions

Each coordinator advertises the keys it can run via Erlang process groups. A candidate must be ready and declare the key. Each coordinator estimates load from the visible owners of its declared keys. Run matching declarations on all eligible nodes.

At reconciliation, pending keys are ordered by descending weight and then by stable lock ID. Each choice counts toward the next key's projected load. A candidate with fewer workers in the same nonempty anti-affinity group wins first. The next comparison is total weight across all groups, then the configured balancer. Ungrouped workers skip the group comparison.

These reservations are local to the calculation. Membership can lag, particularly during concurrent starts and network partitions. Placement is a preference. Only the per-key PostgreSQL advisory lock authorizes startup. There is no extra lock or connection per group.

Active mode evaluates one move per settled snapshot when all locally declared keys have visible owners. It considers the source load after subtracting the worker. A move must reduce the group imbalance or improve weight balance without worsening group balance. The source stops its worker before unlocking. The destination still has to claim the key. A handoff can cause brief downtime.

## Connection options

| Option | Meaning |
| --- | --- |
| `namespace` | Defaults to the Repo module. Required with only connection options. Keep it identical across rolling versions. |
| `connection` | Postgrex options for the lock session and optional listener. Pass an empty list for environment defaults. |
| `repo` | Alternative to connection. Read standard connection settings from a module that exports config/0. The Repo pool is never checked out. |
| `name` | Local coordinator atom, default Flock. Use the matching flock option on declarations. |
| `interval` | Base reconciliation interval in milliseconds, default 250. Retries add jitter and connection failures back off. |
| `query_timeout` | Milliseconds to wait for a session reply, default 1000. An ambiguous response discards the session. |
| `balancer` | Breaks ties among eligible nodes, default Flock.Balancer. |
| `rebalance` | `:passive` by default. Use `:active` to allow restarts for better placement. |
| `discovery` | Allowlist of peer node atoms, disabled by default. |

### Session lifetime and SQL

Budget one PostgreSQL connection per coordinator, plus one more when the discovery allowlist is nonempty. For example, three nodes with one coordinator each and discovery enabled use six connections in addition to application pools.

The coordinator confirms the lock connection with a heartbeat before accepting work. Flock disables transparent reconnects and backend replacement because a fresh backend would own none of the previous locks. If either connection fails, Flock closes admission, stops its coordinated workers and retries with a new session unless draining.

The session exposes specific operations. Postgrex binds advisory lock IDs as signed 64-bit integers and passes both arguments to `pg_notify` as parameters. For `LISTEN`, PostgreSQL expects an identifier. Flock accepts only the generated `flock_` prefix followed by 16 lowercase hexadecimal digits and delegates quoting to `Postgrex.Notifications`.

### Connect peers

If your nodes already use distributed Erlang, use the default discovery setting. Otherwise configure distinct node names, a shared distribution cookie and reachable private distribution ports. Only connect trusted nodes. Use TLS distribution on untrusted networks.

```elixir
{Flock,
 namespace: "billing",
 repo: MyApp.Repo,
 discovery: [:"billing_a@host-a.internal", :"billing_b@host-b.internal"]}
```

Each participant with discovery enabled periodically announces its name on a namespace-specific PostgreSQL channel. Receivers only connect to explicitly configured peers. A missed notification can be repaired by a later announcement. Advisory locks still arbitrate when peers cannot see each other. Remote PID lookup and dynamic broadcasts require BEAM connectivity.

### Dynamic membership

A static singleton is declared by every application tree. A dynamic pool keeps requests in memory. A broadcast may reach only part of the cluster or time out after a worker starts. Retry the same key and spec and reconcile the set after membership changes. Newly joined nodes do not inherit prior declarations automatically. A total outage loses every dynamic declaration until the application recreates it.

## Shutdown and recovery

In your application, stop accepting work before draining. For example, the Application callback below can be used when the other application services are still available.

```elixir
@impl true
def prep_stop(state) do
  :ok = Flock.drain()
  state
end
```

Drain is idempotent. The supervisor owns a latch that survives coordinator restarts within the same tree. Replacing the whole tree resets it. Give your orchestrator time to stop all children. The library cannot finish an arbitrary long job within an external deadline.

| Event | Expected response |
| --- | --- |
| A node joins | Existing healthy workers stay put. |
| A worker crashes | A remaining declaration retries after lock release. |
| A session is lost | The node stops coordinated workers once it detects loss. Other sessions may already be competing. |
| The database is down | No new claims succeed. Local unrelated processes can continue. |
| A node drains | Admission closes, local children stop, then the session closes. |

A process paused during a network fault may resume after the database has released its lock. For payments or messages, record a durable operation ID and have the destination reject duplicates. When ordering matters, have the destination validate a durable monotonically increasing generation. Flock supplies neither a fencing token nor an exactly-once delivery protocol.

## Observe a worker

The telemetry event `[:flock, :child, :start]` has a count of one and includes the namespace, key and PID. Keep handlers quick. Avoid sensitive values in keys. Use `Flock.status/0` for local admission state and `Flock.members/0` for a snapshot of connected coordinators. Check the application itself for HTTP readiness.
