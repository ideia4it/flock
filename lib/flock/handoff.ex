defmodule Flock.Handoff do
  @moduledoc """
  Opt-in state transfer for unnamed GenServers. Implement both callbacks
  on the child start module and enable `handoff: true` on its declaration.

      @behaviour Flock.Handoff

      @impl Flock.Handoff
      def handoff(%{busy: true}, %{reason: :rebalance}), do: :defer
      def handoff(state, _context), do: {:ok, state.offset}

      @impl Flock.Handoff
      def restore(offset, state, %{version: 1}), do: {:ok, %{state | offset: offset}}

  Callbacks execute inside the worker. Keep them fast and free of external
  effects. Restore runs after startup and before publication. See the
  [handoff guide](handoff.html) for recovery and failure semantics.
  """
  alias Flock.Checkpoint
  alias Flock.Handoff.Context

  @doc """
  Select portable state. Return `:defer` to skip this checkpoint or voluntary
  move. Drain retries until the configured deadline.

      def handoff(state, %{reason: :checkpoint}), do: {:ok, state.offset}
  """
  @callback handoff(term(), Context.t()) :: {:ok, term()} | :defer
  @doc """
  Merge a snapshot with fresh local state. Reject unsupported versions.

      def restore(_, _, _), do: {:error, :unsupported_version}
  """
  @callback restore(term(), term(), Context.t()) :: {:ok, term()} | {:error, term()}

  @doc false
  def options(options) do
    checkpoint = options[:checkpoint]

    if options[:handoff] || checkpoint do
      %{
        version: positive(options, :version, 1),
        timeout: positive(options, :handoff_timeout, 1000),
        adapter: checkpoint && Keyword.fetch!(checkpoint, :adapter),
        interval: checkpoint && positive(checkpoint, :interval, 5000),
        enabled: Keyword.get(options, :handoff, false)
      }
    end
  end

  defp positive(options, key, default) do
    value = Keyword.get(options, key, default)
    if not is_integer(value) or value <= 0, do: raise(ArgumentError, "invalid #{key}")
    value
  end

  @doc false
  def capture(pid, entry, reason, destination) do
    config = entry.handoff
    deadline = System.monotonic_time(:millisecond) + config.timeout

    context = %Context{
      reason: reason,
      key: entry.key,
      source: node(),
      destination: destination,
      version: config.version,
      deadline: config.timeout
    }

    snapshot(pid, entry, context, deadline)
  end

  defp snapshot(pid, entry, context, deadline) do
    module = elem(entry.spec.start, 0)
    if context.reason != :checkpoint, do: :sys.suspend(pid, context.deadline)
    caller = self()
    token = make_ref()

    :sys.replace_state(
      pid,
      fn state ->
        result = module.handoff(state, context)
        true = result == :defer or match?({:ok, _}, result)
        send(caller, {token, result})
        state
      end,
      context.deadline
    )

    receive do
      {^token, {:ok, data}} ->
        {:ok, {context, data}}

      {^token, :defer} ->
        resume(pid, context)
        retry(pid, entry, context, deadline)
    end
  catch
    kind, _ when kind in [:exit, :error] ->
      resume(pid, context)
      :error
  end

  defp retry(pid, entry, %{reason: :drain} = context, deadline) do
    remaining = deadline - System.monotonic_time(:millisecond)

    if remaining > 10 do
      Process.sleep(10)
      snapshot(pid, entry, %{context | deadline: remaining - 10}, deadline)
    else
      :defer
    end
  end

  defp retry(_, _, _, _), do: :defer

  @doc false
  def resume(pid, context) do
    if context.reason != :checkpoint, do: :sys.resume(pid, context.deadline)
  catch
    :exit, _ -> :error
  end

  @doc false
  def save(namespace, entry, snapshot) do
    config = entry.handoff

    Checkpoint.run(
      fn -> config.adapter.save({namespace, entry.key}, snapshot) end,
      config.timeout
    )
  end

  @doc false
  def load(namespace, %{handoff: %{adapter: adapter} = config} = entry)
      when not is_nil(adapter) do
    Checkpoint.run(fn -> adapter.load({namespace, entry.key}) end, config.timeout)
  end

  def load(_, _), do: :not_found

  @doc false
  def restore(pid, entry, {%Context{} = context, data}) do
    module = elem(entry.spec.start, 0)
    context = %{context | destination: node(), deadline: entry.handoff.timeout}

    :sys.replace_state(
      pid,
      fn initial ->
        {:ok, restored} = module.restore(data, initial, context)
        restored
      end,
      context.deadline
    )

    :ok
  catch
    kind, _ when kind in [:exit, :error] -> :error
  end

  def restore(_, _, _), do: :error
end
