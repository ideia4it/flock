defmodule Flock.MixProject do
  use Mix.Project

  def project do
    [
      app: :flock,
      version: "0.1.0",
      elixir: "~> 1.17",
      test_coverage: [summary: [threshold: 100]],
      description: "Distributed OTP process supervision with PostgreSQL advisory locks",
      source_url: "https://github.com/ideia4it/flock",
      package: [licenses: ["MIT"], links: %{"GitHub" => "https://github.com/ideia4it/flock"}],
      deps: [
        {:postgrex, "~> 0.21"},
        {:telemetry, "~> 1.3"},
        {:credo, "~> 1.7", only: [:dev, :test], runtime: false},
        {:ex_doc, "~> 0.38", only: :dev, runtime: false}
      ]
    ]
  end

  def application, do: [mod: {Flock.Application, []}, extra_applications: [:logger, :crypto]]
end
