defmodule Flock.Discovery do
  @moduledoc false
  alias Flock.Session

  def new(namespace, peers) do
    channel = "flock_" <> Base.encode16(<<Session.id("discovery", namespace)::64>>, case: :lower)
    {channel, Map.new(peers, fn peer -> {encode(peer), peer} end)}
  end

  defp encode(peer), do: Base.url_encode64(Atom.to_string(peer))

  def listen(session, {channel, _}, timeout),
    do: Session.query(session, "LISTEN " <> channel, timeout)

  def announce(session, {channel, _}, timeout) do
    Session.query(session, "SELECT pg_notify('#{channel}', '#{encode(node())}')", timeout)
  end

  def peer({channel, peers}, channel, payload), do: Map.get(peers, payload)
  def peer(_, _, _), do: nil
end
