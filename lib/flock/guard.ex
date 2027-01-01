defmodule Flock.Guard do
  @moduledoc false
  # Watches one runner while it starts its worker. A runner that is blocked in
  # application code cannot react to its supervisor, and its worker may ignore exit
  # signals. The guard ends both when the supervisor goes away. It is a sibling of
  # the runner, so the supervisor cannot finish before they are gone.
  use GenServer, restart: :temporary, shutdown: :infinity
  alias Flock.Runner

  def start_link(runner), do: GenServer.start_link(__MODULE__, runner)

  def release(guard), do: send(guard, :release)

  @impl true
  def init(runner) do
    Process.flag(:trap_exit, true)
    Process.monitor(runner)
    {:ok, runner}
  end

  @impl true
  def handle_info(:release, runner), do: {:stop, :normal, runner}
  def handle_info({:DOWN, _, _, runner, _}, runner), do: {:stop, :normal, runner}

  @impl true
  def terminate(:normal, _), do: :ok
  def terminate(_, runner), do: Runner.abort([runner])
end
