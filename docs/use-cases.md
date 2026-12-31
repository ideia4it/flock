# Choosing a supervision pattern

Choose a pattern based on when your application knows which workers should run. Each example below is an alternative application tree. The examples assume your application provides the worker modules, each with an ordinary OTP child spec and an unnamed process. Run the same tree on every eligible node.

| Work | When do you know the keys? | What to declare |
| --- | --- | --- |
| Recovery loop or scheduler | One key at boot | One `Flock.singleton/1` |
| Consumers for four partitions | A fixed list at boot | One `Flock.singleton/2` per key |
| Accounts activated by users | As the application runs | One `Flock.DynamicSupervisor` plus `ensure_child/3` per active key |

All three patterns use the same coordinator. You can combine them in one tree. Keep keys unique within the namespace and use distinct namespaces for independent environments.

## One recovery loop per cluster

Suppose a billing service scans for interrupted imports. Every replica can do the work, but only one should run the scan at a time. Add the following to your application startup:

```elixir
children = [
  MyApp.Repo,
  {Flock, repo: MyApp.Repo, namespace: "billing"},
  Flock.singleton(MyApp.Recovery)
]

Supervisor.start_link(children, strategy: :one_for_one)
```

The default key is the child spec ID, usually the module name. If your worker takes options, replace the last entry with `Flock.singleton({MyApp.Recovery, interval: 5_000})`.

Once the worker starts, find the node running it from IEx:

```elixir
case Flock.whereis(MyApp.Recovery) do
  nil -> :waiting_for_owner
  pid -> node(pid)
end
```

**During a deploy**, start the new replica first. A healthy worker stays on the old node. Pause intake and call `Flock.drain()` on the old node. Its worker stops before Flock releases the session. A replica with the same declaration can then start a fresh process.

Keep the recovery loop alive between scans. Flock retries even a normal exit. Store a checkpoint after each completed batch and use an idempotency key for external effects. After a database disconnect, an old worker may briefly outlive its lock.

## A fixed set of partition consumers

Suppose your input stream has four partitions. Each partition needs its own consumer, and different nodes can own different partitions. Declare the four keys at boot:

```elixir
consumers =
  for partition <- 0..3 do
    Flock.singleton({MyApp.Consumer, partition}, key: {:partition, partition})
  end

children = [
  MyApp.Repo,
  {Flock, repo: MyApp.Repo, namespace: "events"}
] ++ consumers

Supervisor.start_link(children, strategy: :one_for_one)
```

The explicit key matters because all four child specs normally have the same module ID. Each key gets its own lock. To ask a consumer for its position, implement the corresponding GenServer callback and call:

```elixir
GenServer.call(Flock.via({:partition, 2}), :position)
```

**When a node joins**, Flock leaves healthy owners in place. By default the balancer expresses a preference for new claims. It does not guarantee an even split. On takeover, a consumer should read its last committed offset.

## Spread compute-intensive workers

For a video processor, a report generator and encoders created on demand, use one group across both declaration styles:

```elixir
children = [
  MyApp.Repo,
  {Flock, repo: MyApp.Repo, rebalance: :passive},
  Flock.singleton(MyApp.VideoProcessor, anti_affinity: :heavy, weight: 10),
  Flock.singleton(MyApp.ReportGenerator, anti_affinity: :heavy, weight: 5),
  Flock.distributed(MyApp.Encoder, anti_affinity: :heavy, weight: 2)
]

Supervisor.start_link(children, strategy: :one_for_one)
```

When a large video arrives, override the family weight for that key. Use the same options on retries.

```elixir
{:ok, pid} = Flock.start_child(MyApp.Encoder, 42, weight: 8)
Flock.whereis({MyApp.Encoder, 42})
GenServer.call(Flock.via({MyApp.Encoder, 42}), :progress)
:ok = Flock.terminate_child(MyApp.Encoder, 42)
```

Weights are positive integers estimating relative cost. The default is 1. Flock does not sample CPU or memory. A group is a preference across BEAM nodes. Two VMs on one host can still compete for the same CPU.

| Available nodes | Expected placement for three heavy workers |
| --- | --- |
| One | All three run together. |
| Two | Prefer two on one node and one on the other. |
| Three | Prefer one on each node. |

These examples assume all nodes are visible and eligible when placing the work. With passive placement, joining nodes only affect new claims. With `:active`, an existing worker can stop and restart elsewhere. Save checkpoints before enabling it. A new PID has fresh memory.

## One worker per active account

Suppose an account becomes active after boot. The application knows which accounts are active and can list them again after a restart. For a single worker family, add `Flock.distributed(MyApp.Account)` after Flock and call `Flock.start_child(MyApp.Account, 42)`. Its key is `{MyApp.Account, 42}`. Replay the same requests after joins and restarts.

If you need a custom group name or key, use the lower-level API instead:

```elixir
children = [
  MyApp.Repo,
  {Flock, repo: MyApp.Repo, namespace: "billing"},
  {Flock.DynamicSupervisor, name: MyApp.Accounts}
]

Supervisor.start_link(children, strategy: :one_for_one)
```

`MyApp.Accounts` is a registered name. You do not have to implement a module with that name. This group stores desired child specs in memory and shares the coordinator's database session. It starts empty.

After recording account 42 as active, request its worker:

```elixir
key = {:account, 42}
worker = {MyApp.Account, 42}

case Flock.DynamicSupervisor.ensure_child(MyApp.Accounts, worker, key: key) do
  {:ok, pid} -> {:running_on, node(pid)}
  {:error, :timeout} -> :still_declared
  {:error, :conflict} -> :check_key_and_child_spec
  {:error, :unavailable} -> :retry_after_recovery
end
```

Repeated requests with the same key and spec return the existing PID while the owner remains healthy and visible. A timeout only ends the wait. Keep the same key when retrying.

**When a node joins or reconnects**, replay active keys from your application's source of truth. Dynamic declarations only reach currently visible members. For example, if your application exposes a list of active account IDs:

```elixir
for account_id <- MyApp.Billing.active_account_ids() do
  result = Flock.DynamicSupervisor.ensure_child(
    MyApp.Accounts,
    {MyApp.Account, account_id},
    key: {:account, account_id}
  )

  {account_id, result}
end
```

Inspect the results and retry transient failures. Reconcile removals too. When account 42 closes, remove it from the active set first, then withdraw the declaration:

```elixir
:ok = Flock.DynamicSupervisor.terminate_child(MyApp.Accounts, {:account, 42})
```

A disconnected peer can miss the withdrawal. Repeat it when that peer rejoins. If the full list is known at boot, the fixed partition pattern avoids this replay step.

## What the cluster needs

All candidates must reach the same writable PostgreSQL database. Connected BEAM nodes are needed for remote PID lookup, placement across visible peers and dynamic broadcasts. If your application already connects the nodes, keep discovery disabled. Otherwise see [peer discovery and connection options](architecture.md).

To run the singleton and account patterns without writing worker modules, run `mix run examples/counter.exs` from a checkout with Postgrex environment variables set.
