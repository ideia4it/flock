defmodule Flock.Application do
  @moduledoc false
  use Application

  def start(_, _) do
    Supervisor.start_link([%{id: Flock.Groups, start: {:pg, :start_link, [Flock.Groups]}}],
      strategy: :one_for_one
    )
  end
end
