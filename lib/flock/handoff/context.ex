defmodule Flock.Handoff.Context do
  @moduledoc """
  Metadata passed to snapshot and restore callbacks.

  `deadline` is the remaining callback budget in milliseconds. A checkpoint
  has no destination until restored. `version` identifies the writer's schema.

      %Flock.Handoff.Context{reason: :drain, key: :video, version: 2}
  """
  defstruct [:reason, :key, :source, :destination, :deadline, :version]

  @type t :: %__MODULE__{
          reason: :checkpoint | :manual | :drain | :rebalance,
          key: term(),
          source: node(),
          destination: node() | nil,
          deadline: non_neg_integer(),
          version: pos_integer()
        }
end
