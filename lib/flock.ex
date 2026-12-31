defmodule Flock do
  @moduledoc """
  Coordinates OTP children using a dedicated PostgreSQL session.

  Start one instance per node before its declarations. Use the same namespace
  on all participants and a different namespace for every independent deployment.

      {Flock, connection: [database: "app"], namespace: "billing"}
      Flock.singleton(MyApp.Scheduler, key: :scheduler)

  Locks are session scoped. Persist durable work and deduplicate external effects
  in your application. A paused owner can outlive its database session.
  """
  use Supervisor

  @doc "Starts a supervision tree with one coordinator. The default coordinator name is Flock."
  def start_link(opts), do: Supervisor.start_link(__MODULE__, opts)

  @impl true
  def init(opts) do
    # Lookup must work from inside a child init, while the coordinator is waiting.
    :persistent_term.put(
      {Flock, Keyword.get(opts, :name, Flock)},
      Keyword.fetch!(opts, :namespace)
    )

    latch = :atomics.new(1, [])
    Supervisor.init([{Flock.Coordinator, {opts, latch}}], strategy: :one_for_one)
  end

  @doc "Returns a conventional OTP child spec. Declare it on every eligible node."
  def singleton(child, opts \\ []) do
    spec = Supervisor.child_spec(child, [])
    key = Keyword.get(opts, :key, spec.id)
    name = Keyword.get(opts, :flock, __MODULE__)

    %{
      id: {__MODULE__, name, key},
      start: {Flock.Declarations, :start_link, [[flock: name, initial: [{key, spec}]]]},
      shutdown: :infinity
    }
  end

  @doc "Stops coordinated children before releasing ownership. A drained instance stays closed until its tree is replaced."
  def drain(server \\ __MODULE__), do: GenServer.call(server, :drain, :infinity)

  @doc "Returns :ready, :disconnected or :draining."
  def status(server \\ __MODULE__), do: GenServer.call(server, :status)

  @doc "Returns a local or remote PID from the connected BEAM group, or nil."
  def whereis(key, server \\ __MODULE__) do
    ns = :persistent_term.get({Flock, server})
    :pg.get_members(Flock.Groups, {ns, :worker, key}) |> List.first()
  end

  @doc "A lookup address for GenServer.call/3 and cast/2. Flock handles registration."
  def via(key, server \\ __MODULE__), do: {:via, Flock.Registry, {server, key}}

  @doc "Lists currently connected coordinator PIDs in this namespace."
  def members(server \\ __MODULE__) do
    ns = :persistent_term.get({Flock, server})
    :pg.get_members(Flock.Groups, {ns, :ready})
  end
end

defmodule Flock.Registry do
  @moduledoc false
  def whereis_name({server, key}), do: Flock.whereis(key, server) || :undefined

  def send(name, msg) do
    case whereis_name(name) do
      :undefined -> exit({:badarg, {name, msg}})
      pid -> Kernel.send(pid, msg)
    end
  end
end

defmodule Flock.Application do
  @moduledoc false
  use Application

  def start(_, _) do
    Supervisor.start_link([%{id: Flock.Groups, start: {:pg, :start_link, [Flock.Groups]}}],
      strategy: :one_for_one
    )
  end
end
