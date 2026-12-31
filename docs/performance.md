# Failures and performance

## Flock smoke benchmark

Use a disposable database and the same connection environment as the counter example. Run from the repository root.

```sh
KEYS=1000 CLIENTS=16 mix run bench/load.exs
```

One local run used Elixir 1.18.4, OTP 27, one BEAM node and a Docker port forwarded to PostgreSQL 18.7 on localhost. The container had 2 CPUs and 512 MiB. The benchmark runs up to 16 concurrent tasks and starts minimal Agent children. It checks that repeat requests return the same PID. Latency measures the operation within each task. Throughput includes task scheduling.

| Operation | Calls | Calls/s | p50 (µs) | p95 (µs) | p99 (µs) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Start a new key | 1,000 | 6,007 | 2,534 | 3,288 | 5,030 |
| Ensure an existing key | 10,000 | 136,214 | 28 | 47 | 61 |
| Local PID lookup | 10,000 | 291,011 | 0.166 | 0.250 | 0.375 |

Draining 1,000 idle Agents took 10.969 ms. This measures local shutdown, not successor readiness. Real workers with termination callbacks can take much longer. One closed-loop sample does not predict sustained production capacity or network failover latency. The extended campaign below remains a proposal.

## PostgreSQL baseline, 2026-12-30

Only PostgreSQL 18.7 was measured, using `pgbench` in a disposable Linux amd64 container on an arm64 host. The container had 2 CPUs and 512 MiB of memory, and used a Unix socket with no external traffic. Each configuration ran once, with two threads requested, prepared statements and 1,000 iterations per client. The average reported by `pgbench` excludes the initial connection.

These values are a sanity check for the lab. Emulation, the small sample, and the absence of both a network and the BEAM limit any comparison.

| Operation | Clients | Iterations | Average per iteration | Iterations/s |
|---|---:|---:|---:|---:|
| One key per client | 1 | 1,000 | 0.033 ms | 29,919 |
| One key per client | 3 | 3,000 | 0.068 ms | 44,238 |
| One key per client | 16 | 16,000 | 0.476 ms | 33,580 |
| Rejection of a held key | 16 | 16,000 | 0.348 ms | 45,947 |

In the one-key-per-client runs, each iteration called `pg_try_advisory_lock` with the client's ID and released the key if the call succeeded. There were zero SQL errors. These runs did not count individual acquisitions.

In the contention run, another session held the lock, and the query was written to fail if it managed to acquire it. All 16,000 attempts were rejected as expected.

Two separate checks covered lock release:

- With key 4242 held, the observer terminated the owning backend. A new session was then able to acquire the key.
- The server restarted while key 22 was held. When it returned, there were zero advisory locks, and another session acquired the key.

No Elixir process took part in these experiments. The results say nothing about stopping children, application failover time or duplicate effects.

## Proposed per-test budget

- Aim for less than 1 s of real time per case, including its own setup and cleanup. In the fast suite, warn at 1 s and fail above 2 s. Measure total command duration and shared setup separately to expose hidden costs.
- In the fast path, use a controllable monotonic clock for heartbeats, expiration, backoff and draining. Advance to the next event, and resume through messages, monitors and barriers. Do not wait out a full deadline to prove that no restart occurred. Inspect the history after all expected events have been processed.
- Also keep integration tests that use real PostgreSQL and nodes that are already running. Isolate each case by namespace and session, and confirm that locks and processes are cleaned up. For the physical restart case, measure real time separately and report any duration above 2 s. Do not shorten production parameters to make a test pass.
- Run prolonged stress tests separately from the fast suite. Keep a short version of each failure in the local development cycle. The per-test target does not limit the length of the campaign.

## Proposed benchmark campaign

Run this once the library is available. Scenario numbers refer to the [test journeys](test-journeys.md).

1. Use 1, 3 and 5 nodes with 1, 100 and 1,000 keys. Go higher only after measuring the database's lock capacity. Measure local lookup, creation, contention for the same key and stopping separately. Compare with a local Supervisor and with direct Postgrex on the same host.
2. Warm up for 5 s, measure each combination for 30 s, and repeat five times. Record seeds and versions. Generate load at a fixed rate and measure from the scheduled time, so that time spent queued is included. Increase the rate in steps until the queue grows steadily. Report both offered and completed load.
3. Under stable load, inject one failure per round from scenarios 01, 02, 07, 15 and 18, then combine scenarios 21 through 24. Record the times for detection, lock release, acquisition, first useful response and queue recovery. If recovery does not happen, record the failure explicitly.
4. Measure p50, p95, p99 and maximum latency per operation, along with errors, timeouts, attempts per key, connections, locks, ETS memory, CPU, message queues and restarts. Compare the idle state before and after. Verify that one contended key does not stall the others.
5. Fail the campaign on any ownership violation under stable conditions, restart on a draining node, loss of persisted work or leaked session. During a partition, measure the overlap window and verify deduplication at the receiver. Set performance regression limits only after measuring Flock's variability on stable hardware.
