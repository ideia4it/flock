defmodule Flock.Checkpoint do
  @moduledoc """
  Application-owned storage for versioned snapshots. Use a shared durable
  store for node failure recovery. Keep the envelope opaque and replace it
  atomically. Keys are scoped to the coordinator namespace.

      checkpoint: [interval: 5_000, adapter: MyApp.Store]
  """
  @doc """
  Persist the envelope before returning `:ok`.

      MyApp.Store.save({"billing", :video}, envelope)
  """
  @callback save({term(), term()}, term()) :: :ok | {:error, term()}
  @doc """
  Return `:not_found` only when starting from scratch is safe.

      {:ok, envelope} = MyApp.Store.load({"billing", :video})
  """
  @callback load({term(), term()}) :: {:ok, term()} | :not_found | {:error, term()}

  @doc false
  def run(operation, timeout) do
    task =
      Task.async(fn ->
        try do
          operation.()
        catch
          _, _ -> :error
        end
      end)

    case Task.yield(task, timeout) || Task.shutdown(task, :brutal_kill) do
      {:ok, result} -> result
      _ -> :error
    end
  end
end
