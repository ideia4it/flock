defmodule Flock.Session do
  @moduledoc false
  @behaviour Postgrex.SimpleConnection
  alias Postgrex.SimpleConnection

  def start_link(options) do
    SimpleConnection.start_link(
      __MODULE__,
      self(),
      Keyword.merge(options, auto_reconnect: false, sync_connect: true)
    )
  end

  def id(namespace, key) do
    <<id::signed-64, _::binary>> =
      :crypto.hash(
        :sha256,
        :erlang.term_to_binary({namespace, key}, [:deterministic, minor_version: 2])
      )

    id
  end

  def query(session, sql, timeout) do
    case SimpleConnection.call(session, sql, timeout) do
      [%Postgrex.Result{rows: [[value]]}] -> {:ok, value}
      [%Postgrex.Result{command: :listen}] -> :ok
      _ -> :error
    end
  catch
    :exit, _ -> :error
  end

  @impl true
  def init(owner), do: {:ok, {owner, nil}}
  @impl true
  def notify(channel, payload, {owner, _}) do
    send(owner, {:announcement, self(), channel, payload})
    :ok
  end

  @impl true
  def handle_call(sql, from, {owner, _}), do: {:query, sql, {owner, from}}
  @impl true
  def handle_result(result, {owner, from}) do
    SimpleConnection.reply(from, result)
    {:noreply, {owner, nil}}
  end
end
