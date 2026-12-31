defmodule Flock.Declarations do
  @moduledoc false
  use GenServer

  def start_link(opts), do: GenServer.start_link(__MODULE__, opts, Keyword.take(opts, [:name]))
  @impl true
  def init(opts) do
    Process.flag(:trap_exit, true)

    state = %{
      server: Keyword.get(opts, :flock, Flock),
      specs: Map.new(Keyword.get(opts, :initial, [])),
      pool: opts[:name],
      monitor: nil,
      ns: nil
    }

    {:ok, attach(state)}
  end

  defp attach(s) do
    case Process.whereis(s.server) do
      nil ->
        Process.send_after(self(), :attach, 25)
        s

      pid ->
        ref = Process.monitor(pid)
        ns = GenServer.call(pid, :namespace, :infinity)
        if s.pool, do: :pg.join(Flock.Groups, {ns, :pool, s.pool}, self())

        Enum.each(s.specs, fn {k, spec} ->
          :ok = GenServer.call(pid, {:declare, self(), k, spec}, :infinity)
        end)

        %{s | monitor: ref, ns: ns}
    end
  end

  @impl true
  def handle_info({:DOWN, ref, _, _, _}, %{monitor: ref} = s) do
    if s.pool, do: :pg.leave(Flock.Groups, {s.ns, :pool, s.pool}, self())
    {:noreply, attach(%{s | monitor: nil})}
  end

  def handle_info(:attach, s), do: {:noreply, attach(s)}
  def handle_info(_, s), do: {:noreply, s}

  @impl true
  def handle_call(:info, _, s), do: {:reply, {s.server, s.ns}, s}

  def handle_call({:check, _, _}, _, %{monitor: nil} = s), do: {:reply, {:error, :unavailable}, s}

  def handle_call({:check, key, spec}, _, s) do
    result =
      case s.specs do
        %{^key => ^spec} -> :ok
        %{^key => _} -> {:error, :conflict}
        _ -> :ok
      end

    {:reply, result, s}
  end

  def handle_call({:add, key, spec}, _, s) do
    case s.specs do
      %{^key => ^spec} ->
        {:reply, :ok, s}

      %{^key => _} ->
        {:reply, {:error, :conflict}, s}

      _ ->
        case call(s.server, {:declare, self(), key, spec}) do
          :ok -> {:reply, :added, put_in(s.specs[key], spec)}
          error -> {:reply, error, s}
        end
    end
  end

  def handle_call({:remove, key}, _, s) do
    call(s.server, {:remove, self(), key})
    {:reply, :ok, %{s | specs: Map.delete(s.specs, key)}}
  end

  defp call(server, msg) do
    GenServer.call(server, msg, :infinity)
  catch
    :exit, _ -> {:error, :unavailable}
  end
end
