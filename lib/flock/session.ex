defmodule Flock.Session do
  @moduledoc false
  # Holds the locks of one coordinator. They protect running workers, so a session
  # that lost its coordinator stays open until the supervisor of its workers is
  # gone too. The coordinator removes the link before it takes the first lock.
  use GenServer

  def start_link(options, workers \\ self()),
    do: GenServer.start_link(__MODULE__, {self(), workers, options})

  def id(namespace, key) do
    <<id::signed-64, _::binary>> =
      :crypto.hash(
        :sha256,
        :erlang.term_to_binary({namespace, key}, [:deterministic, minor_version: 2])
      )

    id
  end

  def heartbeat(session, timeout), do: call(session, :heartbeat, timeout)

  def try_lock(session, lock_id, timeout) when is_integer(lock_id),
    do: call(session, {:try_lock, lock_id}, timeout)

  def unlock(session, lock_id, timeout) when is_integer(lock_id),
    do: unlock_all(session, [lock_id], timeout)

  # Succeeds only if this backend held every lock.
  def unlock_all(session, lock_ids, timeout) when is_list(lock_ids),
    do: call(session, {:unlock, lock_ids}, timeout)

  def listen(session, channel, timeout) do
    if Regex.match?(~r/\Aflock_[0-9a-f]{16}\z/, channel),
      do: call(session, {:listen, channel}, timeout),
      else: :error
  end

  def notify(session, channel, payload, timeout),
    do: call(session, {:notify, channel, payload}, timeout)

  defp call(session, operation, timeout) do
    GenServer.call(session, {operation, timeout}, timeout)
  catch
    :exit, _ -> :error
  end

  @impl true
  def init({owner, workers, options}) do
    Process.monitor(owner)

    # A replacement backend would silently lose every session lock.
    pool_options =
      Keyword.merge(options,
        pool: DBConnection.ConnectionPool,
        pool_size: 1,
        max_restarts: 0,
        backoff_type: :stop
      )

    {:ok, connection} = Postgrex.start_link(pool_options)

    {:ok,
     %{
       owner: owner,
       workers: workers,
       connection: connection,
       start_listener: fn -> start_listener(options) end,
       listener: nil
     }}
  end

  @impl true
  def handle_call({{:listen, channel}, timeout}, _, state) do
    {:ok, listener} = state.start_listener.()
    {:ok, reference} = Postgrex.Notifications.listen(listener, channel, timeout: timeout)
    {:reply, :ok, %{state | listener: {listener, reference}}}
  end

  def handle_call({operation, timeout}, _, state) do
    {statement, parameters} = sql(operation)
    result = Postgrex.query(state.connection, statement, parameters, timeout: timeout)

    case result do
      {:ok, %Postgrex.Result{rows: [[value]]}} -> {:reply, {:ok, value}, state}
      {:error, _} -> {:stop, :shutdown, :error, state}
    end
  end

  defp start_listener(options) do
    Postgrex.Notifications.start_link(
      Keyword.merge(options, auto_reconnect: false, sync_connect: true)
    )
  end

  defp sql(:heartbeat), do: {"SELECT pg_backend_pid()", []}
  defp sql({:try_lock, lock_id}), do: {"SELECT pg_try_advisory_lock($1::bigint)", [lock_id]}

  defp sql({:unlock, lock_ids}),
    do:
      {"SELECT bool_and(pg_advisory_unlock(lock_id)) FROM unnest($1::bigint[]) AS lock_id",
       [lock_ids]}

  defp sql({:notify, channel, payload}), do: {"SELECT pg_notify($1, $2)", [channel, payload]}

  @impl true
  def handle_info(
        {:notification, listener, reference, channel, payload},
        %{listener: {listener, reference}} = state
      ) do
    send(state.owner, {:announcement, self(), channel, payload})
    {:noreply, state}
  end

  def handle_info({:DOWN, _, _, owner, _}, %{owner: owner} = state) do
    Process.monitor(state.workers)
    {:noreply, state}
  end

  def handle_info({:DOWN, _, _, workers, _}, %{workers: workers} = state),
    do: {:stop, :shutdown, state}
end
