defmodule Flock.Discovery do
  @moduledoc false
  alias Flock.Session

  def new(ns, peers) do
    channel = "flock_" <> Base.encode16(<<Session.id("discovery", ns)::64>>, case: :lower)
    {channel, Map.new(peers, fn peer -> {encode(peer), peer} end)}
  end

  defp encode(peer), do: Base.url_encode64(Atom.to_string(peer))

  def listen(db, {channel, _}, timeout),
    do: Session.query(db, "LISTEN " <> channel, timeout)

  def announce(db, {channel, _}, timeout) do
    Session.query(db, "SELECT pg_notify('#{channel}', '#{encode(node())}')", timeout)
  end

  def peer({channel, peers}, channel, payload), do: Map.get(peers, payload)
  def peer(_, _, _), do: nil
end
