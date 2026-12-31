defmodule Flock.DynamicSupervisor do
  @moduledoc """
  Declares workers whose keys become known at runtime.

  For a fixed scheduler, use `Flock.singleton/2` alone. For accounts created
  after boot, add a named supervisor on every eligible node:

      children = [
        {Flock, namespace: "billing", repo: MyApp.Repo},
        {Flock.DynamicSupervisor, name: MyApp.Accounts}
      ]

      Supervisor.start_link(children, strategy: :one_for_one)

  The name identifies a group of declarations, sometimes called a pool.
  It does not allocate database connections or prestart any workers.

      {:ok, pid} = Flock.DynamicSupervisor.ensure_child(
        MyApp.Accounts, {MyApp.Account, 42}, key: {:account, 42}
      )

  Declarations live in memory and reach currently connected members. Replay
  desired keys from your application after joins, partitions and restarts.
  See [per-account workers](use-cases.html#one-worker-per-active-account).
  """
  @doc """
  Builds an OTP child spec for a group of dynamic declarations.

  The required `:name` is a local atom shared by convention across nodes.
  Pass `:flock` when the coordinator uses a custom name. Optional defaults
  `:anti_affinity` and `:weight` apply to each worker in the group.

  ## Examples

      iex> spec = Flock.DynamicSupervisor.child_spec(name: MyApp.Accounts)
      iex> spec.id
      MyApp.Accounts
  """
  def child_spec(options) do
    name = Keyword.fetch!(options, :name)
    %{id: name, start: {Flock.Declarations, :start_link, [options]}}
  end

  @doc """
  Declares a worker on visible members and waits for a visible owner.

  Pass a stable `:key` and the same child spec, `:anti_affinity` and `:weight` on every call. The optional
  `:timeout` bounds the wait for discovery in milliseconds (default 1,000).
  A timeout leaves the declaration active. Retry with the same key and spec.

  Returns `{:ok, pid}`, `{:error, :timeout}`, `{:error, :conflict}` for an
  incompatible declaration, or `{:error, :unavailable}` when a member cannot
  accept the request. The local named supervisor must be running.

  ## Examples

      worker = {MyApp.Account, 42}
      options = [key: {:account, 42}, timeout: 500]
      {:ok, pid} = Flock.DynamicSupervisor.ensure_child(MyApp.Accounts, worker, options)
      {:ok, ^pid} = Flock.DynamicSupervisor.ensure_child(MyApp.Accounts, worker, options)
  """
  def ensure_child(pool, child, options) do
    key = Keyword.fetch!(options, :key)
    {defaults, namespace} = GenServer.call(pool, :info)
    spec = Flock.Placement.spec(child, Keyword.merge(defaults, options))

    targets = members(namespace, pool)

    with :ok <- broadcast(targets, {:check, key, spec}), :ok <- add(targets, key, spec) do
      await({namespace, :worker, key}, Keyword.get(options, :timeout, 1000))
    end
  end

  # The initial snapshot and subscription are atomic, so even a fast start
  # between broadcasting and waiting cannot be missed.
  defp await(group, timeout) do
    {ref, pids} = :pg.monitor(Flock.Groups, group)

    try do
      case pids do
        [pid | _] -> {:ok, pid}
        [] -> wait_for_join(ref, group, timeout)
      end
    after
      :pg.demonitor(Flock.Groups, ref)
    end
  end

  defp wait_for_join(ref, group, timeout) do
    receive do
      {^ref, :join, ^group, [pid | _]} -> {:ok, pid}
    after
      timeout -> {:error, :timeout}
    end
  end

  @doc """
  Withdraws a key from currently visible members, contacting the visible owner last.

  Remove the key from the application's desired set first. A disconnected
  member can still hold a declaration. Reconcile removals when it returns.
  Returns `:ok` on success or `{:error, :unavailable}` if a member cannot respond.

  ## Examples

      :ok = Flock.DynamicSupervisor.terminate_child(MyApp.Accounts, {:account, 42})
  """
  def terminate_child(pool, key) do
    {_, namespace} = GenServer.call(pool, :info)
    owner = :pg.get_members(Flock.Groups, {namespace, :worker, key}) |> List.first()

    members(namespace, pool)
    |> Enum.sort_by(fn pid -> is_pid(owner) and node(pid) == node(owner) end)
    |> broadcast({:remove, key})
  end

  defp members(namespace, pool) do
    [Process.whereis(pool) | :pg.get_members(Flock.Groups, {namespace, :pool, pool})]
    |> Enum.uniq()
    |> Enum.sort()
  end

  # Each member keeps the declaration tentative until this caller settles it. The
  # outcome also reaches a member that timed out, because signals stay in order.
  # Plain messages keep 0.1.0 members alive during a rolling upgrade.
  defp add(targets, key, spec) do
    result = broadcast(targets, {:add, key, spec})
    outcome = if result == :ok, do: :commit, else: :rollback
    Enum.each(targets, &send(&1, {outcome, key, self()}))
    result
  end

  defp broadcast(targets, message) do
    Enum.reduce_while(targets, :ok, fn pid, _ ->
      case request(pid, message) do
        reply when reply in [:ok, :added] -> {:cont, :ok}
        error -> {:halt, error}
      end
    end)
  end

  defp request(pid, message) do
    GenServer.call(pid, message)
  catch
    :exit, _ -> {:error, :unavailable}
  end
end
