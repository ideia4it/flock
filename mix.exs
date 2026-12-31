defmodule Flock.MixProject do
  use Mix.Project

  def project do
    [
      app: :flock_otp,
      version: "0.1.0",
      elixir: "~> 1.17",
      test_coverage: [summary: [threshold: 100]],
      description: "Distributed OTP process supervision with PostgreSQL advisory locks",
      source_url: "https://github.com/ideia4it/flock",
      docs: [
        main: "readme",
        logo: "assets/flock.png",
        assets: %{"assets" => "assets"},
        extras: [
          "README.md",
          "docs/use-cases.md",
          "docs/handoff.md",
          "docs/telemetry.md",
          "docs/architecture.md",
          "docs/test-journeys.md",
          "docs/performance.md"
        ],
        before_closing_body_tag: &mermaid/1
      ],
      package: [
        files:
          ~w(lib mix.exs .formatter.exs README.md LICENSE assets/flock.png assets/flock.svg docs/*.md examples bench),
        licenses: ["MIT"],
        links: %{"GitHub" => "https://github.com/ideia4it/flock"}
      ],
      deps: [
        {:postgrex, "~> 0.21"},
        {:telemetry, "~> 1.3"},
        {:credo, "~> 1.7", only: [:dev, :test], runtime: false},
        {:ex_doc, "~> 0.38", only: :dev, runtime: false}
      ]
    ]
  end

  defp mermaid(:html) do
    """
    <script type="module">
      import mermaid from "https://cdn.jsdelivr.net/npm/mermaid@11.12.2/dist/mermaid.esm.min.mjs";
      mermaid.initialize({startOnLoad: false, securityLevel: "strict"});
      function render() {
        const blocks = document.querySelectorAll("pre code.mermaid, pre code.language-mermaid");
        for (const code of blocks) {
          const diagram = document.createElement("div");
          diagram.className = "mermaid";
          diagram.textContent = code.textContent;
          code.parentElement.replaceWith(diagram);
        }
        mermaid.run({querySelector: ".mermaid"});
      }
      window.addEventListener("exdoc:loaded", render);
      render();
    </script>
    """
  end

  defp mermaid(_), do: ""

  def application, do: [mod: {Flock.Application, []}, extra_applications: [:logger, :crypto]]
end
