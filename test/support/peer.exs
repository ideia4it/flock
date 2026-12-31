defmodule FlockLab.Peer do
  def start(children) do
    {:ok, pid} = Supervisor.start_link(children, strategy: :one_for_one)
    Process.unlink(pid)
    {:ok, pid}
  end
end
