defmodule Flock.DocumentationTest do
  use ExUnit.Case, async: true

  doctest Flock
  doctest Flock.Balancer
  doctest Flock.DynamicSupervisor
end
