# Flock test journeys

The following 24 journeys are acceptance criteria. The ExUnit suite covers selected paths. A passing coverage gate means every executable library line was exercised. It does not establish every distributed failure property below.

| Automated checks | What they exercise |
| --- | --- |
| test/cluster_test.exs | Two BEAM VMs discover each other, keep the original PID during a join, then start a fresh worker on the peer after drain. A process-group restart on one of them keeps its workers running and visible. A suspended owner is expected to lose its key and its writes, which fails today. See `docs/design/suspended-nodes.md`. |
| test/shutdown_test.exs | A lock remains held during termination. A child crashing during shutdown or just before drain cannot restart locally. A callback blocked in init or terminate delays neither revocation nor other keys. An uncertain session, or one whose coordinator was killed, keeps its locks until the last worker stops. A killed runner leaves no worker behind. |
| test/handoff_test.exs | State moves between nodes or comes back from a checkpoint. A rejected snapshot falls back to the checkpoint. A slow or broken checkpoint store delays no revocation and never permits a clean start. A read that outlives its coordinator starts no worker. |
| test/flock_test.exs | Contention, backend and listener loss, literal notification payloads, invalid channel rejection, ambiguous replies, reconnection, pool conflicts, coordinator replacement, including during a blocked init, and placement. A process-group crash keeps every worker and its PID. |

Run `mix test --cover --slowest 5` with the database described in the README. The suite uses a suspended session process to simulate missing replies. It stops a whole BEAM VM to simulate a suspended machine. It does not reproduce a network partition. Full three-node chaos, external effect deduplication and HTTP rollout tests remain separate lab work. See [Failures and performance](performance.md) for measurements.

The contract under evaluation is per-key supervision using session-level advisory locks on a single PostgreSQL primary. The library creates no tables. ETS may speed up local lookups, but its contents must be rebuildable. The application declares the keys it wants running and persists the progress of its own work.

## Test lab

Use three independent BEAM VMs (A, B and C), a disposable PostgreSQL server, a proxy that can inject faults per connection, and an external observer. Give the library a database user that can connect but cannot create objects. Use one dedicated lock connection per coordinator and a separate listener when discovery is enabled. Avoid transaction pooling. Confine all fault injection to the lab.

The observer collects events over a channel that does not depend on the lock session. Record the order of receipt, key, node, child PID, PostgreSQL backend PID, local connection generation, start, stop, reason and effect ID. Cross-check these against `pg_locks` and a test service that records every attempt and accepts idempotency keys. A single lock in the database does not prove that only one process is alive.

Synchronize with barriers and monitored events. Follow the [time budget and load plan](performance.md). Keep real test time separate from simulated deadlines, and measure session release independently of election.

In these scenarios, "owner" means the node whose session holds the lock for a key, and "effect" means an externally visible action performed by a child.

## P0: Ownership and failures

### 01. Session terminated while the owner is alive

A runs two keys, B waits, and C holds a third key. Terminate only A's coordination backend and keep the effects channel available. B must be able to take over once the locks are released. When A detects the disconnect, it must invalidate both ownerships, block new admissions and stop the old children. C keeps working. After reconnecting, A must acquire each key again. Measure any overlap in effects, including overlap before detection.

### 02. Silent partition and paused owner

Block traffic between A and the database without closing the socket. B must not start while the database still holds the lock. Verify that A's watchdog stops admitting work when its deadline expires.

Repeat by pausing A's VM, terminating its session from the observer, and resuming A after B has started. Force an old operation to be in flight. The test receiver must expose repeated attempts and, with idempotency enabled, apply the effect once. Without that protection, record the duplication as a limit of the contract. Never infer the right to write from ETS.

### 03. Simultaneous contention and reentrant locks

Release 100 calls for the same key on A, then repeat with the calls split across A, B and C. Hold the child in `init` until every call has entered. Under stable conditions, count exactly one `init`. All successful calls must return the same PID. A single stop must release the lock to another session. Repeat with two distinct keys while one is busy, and confirm that the free key makes progress.

### 04. Partial startup and local failure

In separate runs, force `init` to return an error, return `:ignore`, and crash before registration. Check that no PID or lock is left behind and that another attempt can start.

Then kill only the coordinator while the VM stays alive. Children from the previous generation must stop before a new local generation takes over. Verify that a late `DOWN` message does not remove the new owner.

### 05. Planned handoff

With a short job on A and B ready, start draining A. Send new calls during the drain. A refuses new admissions, finishes the job, observes the child's `DOWN`, and only then releases the lock. B starts after the release. Confirm the observed order, measure the interval without an owner, and verify that repeated drain calls finish without starting another transfer.

### 06. Abrupt crash and full restart

Kill A without running shutdown callbacks. B or C must resume the declared key within the target time after the lock is released. Next, shut down every node, erase all local state and restart. Check that the active keys equal the list supplied by the application. A key that existed only in memory must not reappear on its own.

### 07. Database unavailable at startup and during operation

Start without PostgreSQL, bring it back, and then restart it while children are active. Without a confirmed session, no new coordinated child may start. Independent local children remain available. After recovery, there must be a new election with spaced-out attempts and no reliance on old ETS entries. Check that no DDL was issued and no sessions leaked.

### 08. Isolation between applications and versions

Run two versions with the same namespace and key, then repeat with different namespaces. The versions must derive the same lock key in the first case and operate independently in the second. Use fixed serialization test vectors. Simulate a lock-key collision and verify that a conflict never returns the PID of a different key.

## P1: Distribution and discovery

### 09. Balancing and affinity

Distribute 3,000 deterministic keys between A and B. Repeat with the node order reversed. Each key must have the same winner. Add C and verify that a key's preference changes only if its new winner is C. Remove C and check that the original result returns. Record the distribution per node. Keys with the same affinity choose the same candidate. A change in preference does not interrupt healthy running children.

### 10. Incomplete discovery

Drop join notifications and partition the BEAM network while the database stays reachable. Force divergent member lists. A node that loses the database race must wait, even if it is the preferred candidate. Restore the network without sending another notification. Periodic reconciliation must recover the members. Repeat with built-in discovery disabled and members supplied by the application.

### 11. Remote registry lookup during an ownership change

Look up the process through `:via` from C, suspend the lookup after it resolves the PID, and remove the owner. An explicit failure or bounded timeout is acceptable during the change. A new lookup after convergence must find the new PID. Confirm that the library does not automatically resend a call that has an external effect and an uncertain outcome.

## Application integration: Deployment with long-running work

### 12. Version change during a conversation

Use synthetic data. Start A on the previous version, persist 100 numbered messages, and start a checkpointed job that runs longer than the drain deadline. Start B on the new version and hold back its readiness. A must keep serving traffic. Let B become ready, switch traffic, and drain A. In a separate variant, make readiness fail and keep A active.

The external client records HTTP status, version, WebSocket disconnects and the last acknowledged event. In the healthy rollout, require:

- zero 5xx responses and zero probe timeouts
- reconnection that resumes from the cursor
- all 100 IDs processed without gaps
- resumption from the latest checkpoint
- one accepted effect per ID
- no recovery of work that still belongs to another node

Measure the interval without an owner separately from HTTP unavailability. The queue, checkpoints and deduplication belong to the application.

## P0: Continuity and shutdown

For scenarios 13 through 20, declare key K on every eligible node. Keep a second control key on a healthy node. Record every entry into `init` before any effect, even if the process dies before registering. Monitor the original PID, store a random execution ID, and increment an in-memory counter. Verify intermediate events as well as the final state. Two processes in quick succession can look like one in a final lookup.

Draining begins when the node confirms that admission is closed, before it stops any children. For the rest of that VM's lifetime, no new coordinated `init` may begin on that node. This includes attempts from OTP restarts, reconnections, timers and remote requests. An `init` already in progress must be cancelled or terminated without accepting new work.

Check the event history until the VM exits. If a node is kept in the draining state, advance all pending timers and observe at least two complete reconciliation rounds.

### 13. A node without the key joins, leaves and returns

A runs K. Choose a key that the balancer would now assign to C. Add C, wait for convergence, drain C, and start it again. Repeat with an abrupt crash of C. Query K after each step. Require A's original PID and execution ID, an increasing counter, exactly one `init`, and no `DOWN` from the child. A membership change influences only new admissions.

### 14. Isolated process failure on a healthy node

With A's session and supervisor intact, kill only K's child during a job. For the proposed permanent restart policy, expect one `DOWN` and exactly one new local `init` with a different PID. B and C do not start K. The control key keeps its PID.

Repeat with consecutive failures until they exceed the configured restart budget. Confirm that the node stops trying to recover K before releasing the key to a healthy candidate. Record why it gave up, and verify that the failing process does not migrate between nodes in a loop.

### 15. Child failure in the middle of shutdown

Keep A alive after confirming the drain, and hold the child at a barrier before it stops. Kill the child. In separate rounds, trigger a normal exit, a failure and a shutdown timeout. While B and C compete for K, issue simultaneous `ensure_child` and recovery requests.

Require zero new `init` calls on A after admission closes. With an intact session, observe `DOWN` before the unlock. Exactly one of B and C takes over and answers for K before A is allowed to finish shutting down. A's final exit must not cause a second transfer.

### 16. Restart scheduled before draining

Fail the child on A and freeze the restart attempt before `init`. Confirm the drain, then release the attempt, fire the old timer and deliver a delayed remote request. Repeat with a pending lock acquisition and with an `init` already in progress. Check that late work does not reopen admission, that any lock acquired late is released after the stop, and that only the successor serves K. Repeat just before the drain barrier to test the boundary of the race.

### 17. Real SIGTERM and work recovery

Send SIGTERM to A's release process without calling drain manually. Observe admission closing before the supervisors shut down. Repeat with work that finishes before the deadline and work that exceeds it.

In the first case, require the original PID to complete the work and the successor not to repeat it. In the second, the application resumes from the checkpoint on the successor and deduplicates the in-flight effect. Compare with the abrupt SIGKILL failure in scenario 06. Do not expect shutdown callbacks after SIGKILL.

### 18. Reconnection during draining

After drain is confirmed, drop and restore A's session, restart the local coordinator, and force another round of member discovery. Repeat each failure separately. A must remain ineligible even if it loses the coordinator's ETS table. Require zero local restarts, one healthy successor, and no deactivation of that successor when A exits. Apply the overlap limits from scenarios 01 and 02.

### 19. Two nodes leaving and no successor ready

Drain A and B simultaneously while C is still starting. Confirm that none of the three accepts new ownership until C is ready. After the previous owners stop, keep K pending in the application's key source. Make C eligible and require exactly one activation. Repeat with a full cluster shutdown. During a global shutdown, no key may start again on a node that has already closed admission.

### 20. Intentional removal and recovery after return

Remove K from the source of desired keys, confirm the update on all three nodes, and explicitly request that K stop. Force reconciliation, old notifications, and A leaving and returning. Require zero reactivations across the cluster until K is explicitly declared again.

In the variant where K remains desired, shut down A, wait for B to take over, and bring A back with the same name and a new boot identity. B's PID must stay alive, and no old attempt from A may regain ownership.

## P0: Database recovery under load

### 21. Loss of every session with work in flight

With A, B and C active, keep the effects receiver independent of the database. Restart PostgreSQL. Each node that detects the loss blocks admissions and stops the coordinated children tied to the lost session. No independent local process may restart. After the database returns, require new acquisitions, one owner per desired key after convergence, and resumption from the latest confirmed checkpoint. Measure late attempts from the previous owner. Do not promote another node while the entire database is down.

### 22. Lost acquisition response

Let the acquisition request reach PostgreSQL, but hold the response in the proxy. Confirm the lock in `pg_locks` from another session. The requester does not start the child without confirmation. When the deadline expires, discard the session whose outcome is uncertain. Do not retry the reentrant acquisition on that session. The successor waits for the lock to be released, and an old response must not reactivate the previous owner.

### 23. Intermittent reconnections

Alternate database availability and unavailability ten times with a controlled clock. Use fixed seeds for random delays. Require at most one reconnection attempt in flight per coordinator, regardless of the number of keys. Events from previous sessions must not stop new children. After stabilization, check that there is one owner per key, one coordination session per active node, and no continuously growing queue.

### 24. Database returns during shutdown

Drain A during a total database outage. Restore A's connection first while B and C remain isolated. A does not reacquire keys or start children. Reconnect B and C simultaneously, and confirm that only one of them takes each desired key. Keep A alive until the check is complete. Repeat with the reconnection order reversed.

## Review criteria

In the stress campaign, run each P0 scenario 30 times with recorded seeds, and save the timeline of every failure. Record the PostgreSQL and OTP versions, network parameters, detection time, release time, election time, overlap and duplicate effects.

Block integration on any of these results:

- a healthy child restarts because of a membership change
- a key is activated locally after draining begins
- a desired key has a ready candidate but still has no successor after convergence
- an effect is duplicated with deduplication enabled
- a message is lost
- ownership is acquired without a valid session
- old ownership is reused

Run the P1 scenarios before publishing the corresponding APIs. Run scenario 12 before enabling deployments with multiple versions running at once.
