# Monitoring Flock

Use `Flock.Metrics.snapshot()` for current distribution. Each visible coordinator returns its node, status, local worker count, total weight, number of declarations, pending transfers and worker counts grouped by start module. The default timeout is 350 ms per coordinator. Slow coordinators appear as unavailable without counts. A BEAM partition hides disconnected peers. A database disconnect leaves the coordinator visible with status `:disconnected`.

```elixir
for %{node: name, workers: workers, weight: weight} <- Flock.Metrics.snapshot() do
  {name, workers, weight}
end
```

Sum worker counts across responding members. Declarations can be replicated, so never sum them to count distinct keys. Weight estimates relative workload. It does not measure CPU.

## Events

Event names below use dotted notation. For example, `flock.lock.attempt` is emitted as `[:flock, :lock, :attempt]`. All metadata includes `:node` and `:namespace`. Durations use native time units.

| Event | Measurements | Additional metadata |
| --- | --- | --- |
| flock.coordinator.sample | workers, declared, incoming, weight, nodes | status |
| flock.session.change | count | status (ready, failed, disconnected or draining) |
| flock.lock.attempt | count, duration | result (acquired, busy or error) |
| flock.child.start | count | key, pid |
| flock.child.stop | count | reason (exit or shutdown) |
| flock.child.failure | count | reason (startup) |
| flock.checkpoint.save | count, duration | result (ok, defer or error) |
| flock.handoff.transfer | count, duration | reason and result of preparation, before release |
| flock.handoff.restore | count, duration | result (ok or error) |

Samples run on reconciliation and disconnect. They count a worker once it has started. A stop event reports local termination or a monitored exit. An abrupt VM loss cannot emit a final event. A transfer reports preparation at the source. Check restore events separately to observe the destination.

## Phoenix metrics

Add these definitions to your application's Telemetry.Metrics list:

```elixir
import Telemetry.Metrics

[
  last_value("flock.coordinator.sample.workers", tags: [:node]),
  last_value("flock.coordinator.sample.weight", tags: [:node]),
  counter("flock.child.stop.count", tags: [:node, :reason]),
  summary("flock.lock.attempt.duration", unit: {:native, :millisecond}, tags: [:result]),
  counter("flock.handoff.restore.count", tags: [:result])
]
```

Handlers run synchronously. Avoid blocking work and never use PIDs or user keys as metric labels. The optional [Flock LiveDashboard page](https://github.com/ideia4it/flock_live_dashboard) reads snapshots directly and needs no event history.
