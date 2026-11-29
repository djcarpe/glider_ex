defmodule Glider.MixProject do
  use Mix.Project

  @version "0.1.0"
  @source_url "https://github.com/example/glider_ex"

  def project do
    [
      app: :glider_ex,
      version: @version,
      # test/support/ holds modules the tests load, not tests
      test_ignore_filters: [&String.starts_with?(&1, "test/support/")],
      elixir: "~> 1.15",
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      aliases: aliases(),
      description:
        "Elixir bindings for glider, an embeddable property-graph database with built-in graph algorithms.",
      package: package(),
      docs: docs(),
      name: "Glider",
      source_url: @source_url
    ]
  end

  def application do
    [extra_applications: [:logger]]
  end

  defp deps do
    [
      {:rustler, "~> 0.37"},
      # The BEAM's instrumentation contract: glider emits events, the host
      # decides where they go (see Glider.Telemetry).
      {:telemetry, "~> 1.1"},
      # Only for Glider.OpenTelemetry; without it that module reports
      # {:error, :opentelemetry_not_loaded} and nothing else changes.
      {:opentelemetry_api, "~> 1.4", optional: true},
      {:opentelemetry, "~> 1.5", only: :test},
      {:ex_doc, "~> 0.34", only: :dev, runtime: false},
      {:benchee, "~> 1.3", only: [:dev, :bench], runtime: false}
    ]
  end

  defp aliases do
    [
      compile: ["compile", &prune_stray_artifacts/1],
      test: ["compile", &prune_stray_artifacts/1, "test"],
      bench: ["compile", &prune_stray_artifacts/1, &run_benchmarks/1]
    ]
  end

  # Rustler copies every `:lib` artifact cargo reports into priv/native. glider
  # is a path dependency whose crate-type includes rlib/cdylib/staticlib for its
  # own mobile and FFI story, so its rlib lands here too — renamed to
  # `glider.so`, loaded by nothing, and about 6 MB of dead weight in any
  # release. Only the NIF itself belongs here.
  defp prune_stray_artifacts(_args) do
    dir = "priv/native"

    if File.dir?(dir) do
      for file <- File.ls!(dir), not String.starts_with?(file, "glider_nif") do
        File.rm(Path.join(dir, file))
      end
    end

    :ok
  end

  # `mix bench` runs every script in bench/, or just the ones named:
  #     mix bench            # all
  #     mix bench queries    # bench/queries.exs
  defp run_benchmarks(args) do
    scripts =
      case args do
        [] -> "bench/*.exs" |> Path.wildcard() |> Enum.sort()
        names -> Enum.map(names, &Path.join("bench", String.trim_trailing(&1, ".exs") <> ".exs"))
      end

    Enum.each(scripts, fn script ->
      unless File.exists?(script), do: Mix.raise("no such benchmark: #{script}")
      Mix.shell().info("\n== #{script} ==")
      # `mix run` compiles the script; Code.eval_file/1 would interpret it, and
      # Benchee measures the call itself — an evaluated function adds microseconds
      # to every scenario, which is a large distortion at this scale.
      Mix.Task.rerun("run", [script])
    end)
  end

  defp package do
    [
      licenses: ["MIT"],
      links: %{"GitHub" => @source_url},
      files: ~w(lib native/glider_nif/src native/glider_nif/Cargo.toml
                native/glider_nif/Cargo.lock mix.exs README.md LICENSE)
    ]
  end

  defp docs do
    [main: "Glider", extras: ["README.md"]]
  end
end
