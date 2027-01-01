# State handoff and checkpoints

Flock normally starts an empty worker after a move. Opt in when a long-lived GenServer can safely pause and export a small snapshot. An encoder can export a completed segment number and open new file handles on the destination.

```elixir
Flock.singleton({MyApp.Encoder, 42},
  key: {:encoder, 42},
  handoff: true,
  version: 2,
  handoff_timeout: 1_000,
  checkpoint: [interval: 5_000, adapter: MyApp.Checkpoints]
)
```

For a dynamic family put the same options on `Flock.distributed(MyApp.Encoder, ...)`. Then call `Flock.start_child(MyApp.Encoder, 42)`. The dynamic key is `{MyApp.Encoder, 42}`.

## Implement the callbacks

Implement both callbacks on the module that starts the unnamed GenServer. Keep initialization free of external work until recovery finishes. Flock uses OTP system messages to run the callbacks inside the worker after initialization. It only publishes the new PID after a successful restore. Avoid early timers or continuations that start work before restoration.

```elixir
defmodule MyApp.Encoder do
  use GenServer
  @behaviour Flock.Handoff

  def start_link(id), do: GenServer.start_link(__MODULE__, id)

  @impl GenServer
  def init(id), do: {:ok, %{id: id, segment: 0, busy: false}}

  @impl Flock.Handoff
  def handoff(%{busy: true}, %{reason: reason}) when reason in [:manual, :rebalance],
    do: :defer

  def handoff(state, _context), do: {:ok, %{segment: state.segment}}

  @impl Flock.Handoff
  def restore(%{offset: offset}, state, %{version: 1}), do: {:ok, %{state | segment: offset}}
  def restore(%{segment: segment}, state, %{version: 2}), do: {:ok, %{state | segment: segment}}
  def restore(_, _, _), do: {:error, :unsupported_version}
end
```

Use stable data. Exclude PIDs, monitors, references, credentials and sockets. Keep readers compatible with both versions during a rolling deploy. Upgrade readers before changing the writer's version.

## What triggers a snapshot?

| Context reason | Trigger | Effect of returning `:defer` |
| --- | --- | --- |
| `:manual` | Call `Flock.handoff({:encoder, 42}, :"app@second")` on the owner | Keep the worker running and return `:defer`. |
| `:rebalance` | Active placement selects the worker | Keep the worker and reconsider on a later pass. |
| `:drain` | Call `Flock.drain()` before tearing down the application | Retry within the snapshot budget, then finish shutdown. |
| `:checkpoint` | Periodic timer | Skip this write and keep the previous snapshot. |

The context includes the key, source node, destination node (nil for storage), writer version and a relative deadline in milliseconds. The timeout bounds individual operations. Workers are transferred concurrently, so size the adapter's connection pool for a drain that saves many snapshots together. Allow extra time for transport, adapter calls and OTP termination. A direct handoff requires a connected, ready peer declaring the same key with handoff enabled.

```mermaid
sequenceDiagram
  participant A as Owner
  participant B as Destination
  participant P as PostgreSQL
  A->>A: Suspend worker and capture snapshot
  A->>B: Stage versioned snapshot
  B-->>A: Acknowledge receipt
  A->>A: Stop old worker
  A->>P: Release lock
  A->>B: Commit transfer
  B->>P: Acquire lock
  B->>B: Start, restore and publish PID
```

A manual request returns `:ok` after the source releases the worker. Check the registry for the new PID. If the destination does not acknowledge, voluntary moves resume the original worker. During drain the node still shuts down. With no eligible destination and an adapter, drain can save a final snapshot. Use explicit drain before OTP tears down declarations.

## Crash recovery

Checkpoints are optional and independent of direct transfers. Implement `Flock.Checkpoint` in your application. Store the opaque envelope under `{namespace, key}`. Return `:ok` from `save/2` and `{:ok, envelope}`, `:not_found` or `{:error, reason}` from `load/2`. Only `:not_found` permits a clean start. Remove obsolete records when retiring keys. A failed save leaves recovery dependent on the last successful write.

The staged copy lives in memory. A lost destination, network partition or competing claimant can interrupt transfer. A crash may lose progress since the last durable checkpoint.

An offer reserves the key for its destination, and other nodes wait for it. The reservation ends 30 seconds after the offer, whether or not the source committed it:

- If the worker fails to start, the destination keeps the snapshot and retries with it until the reservation ends.
- If the `restore` callback rejects the snapshot, retrying would fail again. The destination stops the unpublished child, discards the snapshot and releases the lock at once. The next owner loads the last checkpoint. Without a checkpoint adapter it starts empty, so accept every version you may still receive.

A checkpoint that fails to load or restore never permits a clean start. Keep effects idempotent. Checkpoints do not recover missing dynamic declarations.
