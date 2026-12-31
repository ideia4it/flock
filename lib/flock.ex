defmodule Flock do
  @moduledoc """
  Supervises long-lived OTP workers across nodes using PostgreSQL advisory locks.

  ## Start with a singleton

  Add these entries to the supervision tree on every node that can run recovery.
  The worker uses its usual OTP child spec. Leave the worker unnamed.

      children = [
        MyApp.Repo,
        {Flock, repo: MyApp.Repo, namespace: "billing"},
        Flock.singleton(MyApp.Recovery)
      ]

      Supervisor.start_link(children, strategy: :one_for_one)

  Each node declares the same key. Only the lock holder starts the worker.
  After a crash Flock retries the declaration, even after a normal exit.
  Use a long-lived worker that can resume from a checkpoint. A one-shot task
  would keep running again.

  ## Choose a declaration

  * One recovery loop for the cluster — use `singleton/2`.
  * A fixed set of partitions — declare one singleton per partition with a distinct key.
  * Accounts created at runtime — add an optional `Flock.DynamicSupervisor`
    and call `Flock.DynamicSupervisor.ensure_child/3` for each account.

  Keys share a namespace across all three patterns. See the
  [use cases](use-cases.html) for complete supervision trees.

  ## Ownership and recovery

  Each coordinator uses one dedicated connection to the same writable PostgreSQL
  database. A worker restarts with fresh memory on takeover. A paused worker
  can outlive its lock. Persist progress and make external effects idempotent.
  See [How ownership works](architecture.html) for connection and shutdown details.
  """
  use Supervisor

  @doc """
  Starts a linked supervisor and its local coordinator.

  In an application, put `{Flock, options}` before its declarations. The returned
  PID belongs to the supervisor. Operations like `status/1` use the coordinator name.

  ## Options

  * `:namespace` — required, stable across participating nodes and rolling releases.
  * `:repo` — module providing database settings through `config/0`.
  * `:connection` — explicit Postgrex options instead of `:repo`. Use `[]` for
    environment defaults. Use a direct or session-pooled connection.
  * `:name` — local coordinator name, defaults to `Flock`.
  * `:interval` — base reconciliation interval in milliseconds, defaults to 250.
  * `:query_timeout` — session reply timeout in milliseconds, defaults to 1,000.
  * `:discovery` — trusted peer node names, defaults to `[]`. A nonempty list
    opens a second connection for notifications.
  * `:balancer` — placement module implementing `Flock.Balancer`.

  ## Examples

  Start directly in an IEx session with Postgrex environment variables set:

      {:ok, supervisor} = Flock.start_link(namespace: "demo", connection: [])
      Supervisor.stop(supervisor)
  """
  def start_link(options), do: Supervisor.start_link(__MODULE__, options)

  @impl true
  def init(options) do
    # Lookup must work from inside a child init, while the coordinator is waiting.
    :persistent_term.put(
      {Flock, Keyword.get(options, :name, Flock)},
      Keyword.fetch!(options, :namespace)
    )

    latch = :atomics.new(1, [])
    Supervisor.init([{Flock.Coordinator, {options, latch}}], strategy: :one_for_one)
  end

  @doc """
  Builds a child spec that keeps a worker declared while the spec is supervised.

  The default key is the OTP child spec ID. Pass `:key` to distinguish instances
  of the same module, and `:flock` to select a named coordinator. Starting the
  declaration does not wait for a visible worker.

  ## Examples

      Flock.singleton(MyApp.Recovery)
      Flock.singleton({MyApp.Consumer, 3}, key: {:partition, 3})

  Inspect the generated child ID without connecting to PostgreSQL:

      iex> child = Flock.singleton({Agent, fn -> 0 end}, key: :counter)
      iex> child.id
      {Flock, Flock, :counter}
  """
  def singleton(child, options \\ []) do
    spec = Supervisor.child_spec(child, [])
    key = Keyword.get(options, :key, spec.id)
    name = Keyword.get(options, :flock, __MODULE__)

    %{
      id: {__MODULE__, name, key},
      start: {Flock.Declarations, :start_link, [[flock: name, initial: [{key, spec}]]]},
      shutdown: :infinity
    }
  end

  @doc """
  Closes local admission, stops coordinated workers and releases the session.

  Pause intake first. The call waits for shutdown. A drained instance stays
  closed across coordinator restarts until its supervision tree is replaced.
  Another eligible node needs the same declarations to take over.

  ## Examples

      :ok = Flock.drain()
      :draining = Flock.status()
  """
  def drain(server \\ __MODULE__), do: GenServer.call(server, :drain, :infinity)

  @doc """
  Returns the local coordinator state.

  * `:ready` — the coordinator can compete for locks. Individual workers may still be starting.
  * `:disconnected` — waiting for the database session to recover.
  * `:draining` — local admission is closed for shutdown.

  ## Examples

      accepting_work? = Flock.status() == :ready
  """
  def status(server \\ __MODULE__), do: GenServer.call(server, :status)

  @doc """
  Looks up a visible local or remote worker by key.

  Returns a PID or `nil`. During handoff a lookup may be stale. Only connected
  BEAM peers can see each other's PIDs. Never use lookup to decide lock ownership.

  ## Examples

      case Flock.whereis(MyApp.Recovery) do
        nil -> :unavailable
        pid -> {:running_on, node(pid)}
      end
  """
  def whereis(key, server \\ __MODULE__) do
    namespace = :persistent_term.get({Flock, server})
    :pg.get_members(Flock.Groups, {namespace, :worker, key}) |> List.first()
  end

  @doc """
  Builds a caller-side address for a worker. Flock publishes the PID after startup.

  Leave the worker unnamed. As with any GenServer call, the caller can exit
  if the worker disappears before it replies.

  ## Examples

      GenServer.call(Flock.via({:account, 42}), :balance)

      iex> Flock.via(:recovery, MyApp.Coordinator)
      {:via, Flock.Registry, {MyApp.Coordinator, :recovery}}
  """
  def via(key, server \\ __MODULE__), do: {:via, Flock.Registry, {server, key}}

  @doc """
  Lists visible ready coordinator PIDs in this namespace.

  Membership is a local snapshot. It can change during discovery and partitions.

  ## Examples

      Flock.members() |> Enum.map(&node/1) |> Enum.uniq()
  """
  def members(server \\ __MODULE__) do
    namespace = :persistent_term.get({Flock, server})
    :pg.get_members(Flock.Groups, {namespace, :ready})
  end
end
