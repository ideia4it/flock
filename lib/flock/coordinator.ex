defmodule Flock.Coordinator do
  @moduledoc false
  use GenServer, shutdown: :infinity
  alias Flock.{Discovery, Session}

  def start_link({opts, _} = args),
    do: GenServer.start_link(__MODULE__, args, name: Keyword.get(opts, :name, Flock))

  @impl true
  def init({opts, latch}) do
    Process.flag(:trap_exit, true)
    {:ok, sup} = DynamicSupervisor.start_link(strategy: :one_for_one)

    connection =
      case Keyword.fetch(opts, :connection) do
        {:ok, c} ->
          c

        :error ->
          Keyword.fetch!(opts, :repo).config()
          |> Keyword.take([
            :username,
            :database,
            :password,
            :hostname,
            :port,
            :ssl,
            :socket_dir,
            :socket,
            :socket_options
          ])
      end

    s = %{
      ns: Keyword.fetch!(opts, :namespace),
      latch: latch,
      sup: sup,
      db: nil,
      connection: Keyword.put_new(connection, :connect_timeout, 1000),
      discovery:
        Discovery.new(Keyword.fetch!(opts, :namespace), Keyword.get(opts, :discovery, [])),
      connecting: %{},
      interval: Keyword.get(opts, :interval, 250),
      timeout: Keyword.get(opts, :query_timeout, 1000),
      balancer: Keyword.get(opts, :balancer, Flock.Balancer),
      wanted: %{},
      active: %{},
      owners: %{},
      failures: 0
    }

    send(self(), :tick)
    {:ok, s}
  end

  @impl true
  def handle_call(:namespace, _, s), do: {:reply, s.ns, s}
  def handle_call(:status, _, s), do: {:reply, status(s), s}

  def handle_call(:drain, _, s) do
    :atomics.put(s.latch, 1, 1)
    {:reply, :ok, disconnect(s)}
  end

  def handle_call({:declare, owner, key, spec}, _, s) do
    id = Session.id(s.ns, key)

    if Map.has_key?(s.wanted, id) do
      {:reply, {:error, :conflict}, s}
    else
      owners = Map.put_new_lazy(s.owners, owner, fn -> Process.monitor(owner) end)
      entry = %{owner: owner, key: key, spec: spec, misses: 0}
      s = %{s | owners: owners, wanted: Map.put(s.wanted, id, entry)}
      {:reply, :ok, s, {:continue, {:claim, id}}}
    end
  end

  def handle_call({:remove, owner, key}, _, s) do
    id = Session.id(s.ns, key)

    case s.wanted[id] do
      %{owner: ^owner, key: ^key} -> {:reply, :ok, remove(s, id)}
      _ -> {:reply, :ok, s}
    end
  end

  @impl true
  def handle_continue({:claim, id}, s), do: {:noreply, claim(s, id)}

  defp status(s) do
    cond do
      :atomics.get(s.latch, 1) == 1 -> :draining
      is_nil(s.db) -> :disconnected
      true -> :ready
    end
  end

  @impl true
  def handle_info(:tick, s) do
    s =
      case status(s) do
        :draining ->
          s

        :disconnected ->
          connect(s)

        :ready ->
          case heartbeat(s) do
            {:ok, _} -> s
            _ -> disconnect(s)
          end
      end

    if status(s) == :draining do
      {:noreply, s}
    else
      s = Enum.reduce(Map.keys(s.wanted), s, fn id, acc -> claim(acc, id) end)
      delay = min(5000, s.interval * Integer.pow(2, min(s.failures, 6)))
      Process.send_after(self(), :tick, delay + :rand.uniform(max(1, div(delay, 4))))
      {:noreply, s}
    end
  end

  def handle_info({:announcement, db, channel, payload}, %{db: db} = s) do
    peer = Discovery.peer(s.discovery, channel, payload)

    if peer && peer != node() && peer not in Node.list() && not Map.has_key?(s.connecting, peer) do
      {_, ref} = spawn_monitor(fn -> Node.connect(peer) end)
      {:noreply, put_in(s.connecting[peer], ref)}
    else
      {:noreply, s}
    end
  end

  def handle_info({:EXIT, db, _}, %{db: db} = s), do: {:noreply, disconnect(s)}

  def handle_info({:EXIT, sup, reason}, %{sup: sup} = s),
    do: {:stop, {:supervisor_exit, reason}, s}

  def handle_info({:DOWN, ref, :process, pid, _}, s) do
    cond do
      ref in Map.values(s.connecting) ->
        {:noreply, %{s | connecting: Map.reject(s.connecting, fn {_, v} -> v == ref end)}}

      s.owners[pid] == ref ->
        {:noreply, withdraw_owner(s, pid)}

      true ->
        child_down(s, ref)
    end
  end

  def handle_info(_, s), do: {:noreply, s}

  defp withdraw_owner(s, pid) do
    s =
      Enum.reduce(s.wanted, s, fn {id, entry}, acc ->
        if entry.owner == pid, do: remove(acc, id), else: acc
      end)

    %{s | owners: Map.delete(s.owners, pid)}
  end

  defp child_down(s, ref) do
    case Enum.find(s.active, fn {_, item} -> item.ref == ref end) do
      nil -> {:noreply, s}
      {id, _} -> {:noreply, release(%{s | active: Map.delete(s.active, id)}, id)}
    end
  end

  defp heartbeat(%{discovery: {_, peers}} = s) when map_size(peers) == 0,
    do: Session.query(s.db, "SELECT 1", s.timeout)

  defp heartbeat(s), do: Discovery.announce(s.db, s.discovery, s.timeout)

  defp connect(s) do
    case Session.start_link(s.connection) do
      {:ok, db} ->
        case listen(db, s) do
          :ok ->
            :pg.join(Flock.Groups, {s.ns, :ready}, self())
            %{s | db: db, failures: 0}

          :error ->
            Process.exit(db, :kill)
            %{s | failures: s.failures + 1}
        end

      _ ->
        %{s | failures: s.failures + 1}
    end
  end

  defp listen(_db, %{discovery: {_, peers}}) when map_size(peers) == 0, do: :ok

  defp listen(db, s), do: Discovery.listen(db, s.discovery, s.timeout)

  defp disconnect(%{db: nil} = s), do: s

  defp disconnect(s) do
    :pg.leave(Flock.Groups, {s.ns, :ready}, self())
    Enum.each(s.active, fn {_, item} -> stop(s, item) end)
    Process.exit(s.db, :kill)
    %{s | active: %{}, db: nil}
  end

  defp claim(s, id) do
    entry = s.wanted[id]

    cond do
      status(s) != :ready or Map.has_key?(s.active, id) ->
        s

      :pg.get_members(Flock.Groups, {s.ns, :worker, entry.key}) != [] ->
        s

      entry.misses == 0 and not preferred?(s, entry.key) ->
        put_in(s.wanted[id].misses, 1)

      true ->
        acquire(s, id, entry)
    end
  end

  defp acquire(s, id, entry) do
    case Session.query(s.db, "SELECT pg_try_advisory_lock(#{id}::bigint)", s.timeout) do
      {:ok, "t"} -> start_child(s, id, entry)
      {:ok, "f"} -> s
      _ -> disconnect(s)
    end
  end

  defp preferred?(s, key) do
    nodes = :pg.get_members(Flock.Groups, {s.ns, :ready}) |> Enum.map(&node/1) |> Enum.uniq()
    nodes == [] or s.balancer.choose_node(key, nodes) == node()
  end

  defp start_child(s, id, entry) do
    spec = Map.put(entry.spec, :restart, :temporary)

    case DynamicSupervisor.start_child(s.sup, spec) do
      {:ok, pid} -> register(s, id, pid, entry.key)
      {:ok, pid, _} -> register(s, id, pid, entry.key)
      _ -> release(s, id)
    end
  end

  defp register(s, id, pid, key) do
    ref = Process.monitor(pid)
    :pg.join(Flock.Groups, {s.ns, :worker, key}, pid)

    :telemetry.execute([:flock, :child, :start], %{count: 1}, %{
      namespace: s.ns,
      key: key,
      pid: pid
    })

    put_in(s.active[id], %{ref: ref, pid: pid, key: key})
  end

  defp stop(s, item) do
    Process.demonitor(item.ref, [:flush])
    if Process.alive?(s.sup), do: DynamicSupervisor.terminate_child(s.sup, item.pid)
    :pg.leave(Flock.Groups, {s.ns, :worker, item.key}, item.pid)
  end

  defp remove(s, id) do
    s = %{s | wanted: Map.delete(s.wanted, id)}

    case Map.pop(s.active, id) do
      {nil, _} ->
        s

      {item, remaining} ->
        stop(s, item)
        release(%{s | active: remaining}, id)
    end
  end

  defp release(s, id) do
    case Session.query(s.db, "SELECT pg_advisory_unlock(#{id}::bigint)", s.timeout) do
      {:ok, "t"} -> s
      _ -> disconnect(s)
    end
  end

  @impl true
  def terminate(_, s) do
    disconnect(s)
    if Process.alive?(s.sup), do: Supervisor.stop(s.sup)
    :ok
  end
end
