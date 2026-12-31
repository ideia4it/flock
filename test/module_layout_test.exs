defmodule Flock.ModuleLayoutTest do
  use ExUnit.Case, async: true

  test "each source file defines at most one module" do
    for file <- ["mix.exs" | Path.wildcard("{lib,test,bench,examples,config}/**/*.{ex,exs}")] do
      ast = file |> File.read!() |> Code.string_to_quoted!(file: file)
      modules = for {:defmodule, _, [name, _]} <- Macro.prewalker(ast), do: Macro.to_string(name)
      assert length(modules) <= 1, "#{file} defines multiple modules: #{Enum.join(modules, ", ")}"
    end
  end
end
