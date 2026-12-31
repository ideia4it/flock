defmodule Flock.Transfer do
  @moduledoc false
  alias Flock.{Handoff, Placement}

  def prepare(namespace, lock_id, pid, entry, reason, destination) do
    ready = :pg.get_members(Flock.Groups, {namespace, :ready})

    target =
      :pg.get_members(Flock.Groups, Placement.candidates(namespace, lock_id))
      |> Enum.find(fn candidate ->
        candidate in ready and node(candidate) != node() and
          (is_nil(destination) or node(candidate) == destination)
      end)

    cond do
      target ->
        with {:ok, snapshot} <- Handoff.capture(pid, entry, reason, node(target)) do
          stage(target, lock_id, pid, snapshot)
        end

      reason == :drain and not is_nil(entry.handoff.adapter) ->
        with {:ok, snapshot} <- Handoff.capture(pid, entry, reason, nil) do
          Handoff.save(namespace, entry, snapshot)
        end

      true ->
        {:error, :unavailable}
    end
  end

  defp stage(target, lock_id, pid, {context, _} = snapshot) do
    token = make_ref()

    case offer(target, {:stage, lock_id, token, snapshot}, context.deadline) do
      :ok ->
        {:ok, target, token}

      _ ->
        send(target, {:expire, lock_id, token})
        Handoff.resume(pid, context)
        {:error, :unavailable}
    end
  end

  defp offer(target, message, timeout) do
    GenServer.call(target, message, timeout)
  catch
    :exit, _ -> :error
  end
end
