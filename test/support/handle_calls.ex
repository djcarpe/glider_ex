defmodule Glider.Test.HandleCalls do
  @moduledoc false
  # Every public function of the library that touches a handle, with one
  # call of each, and those that touch none: the inventory that
  # test/turn_given_back_test.exs checks against the modules' exports and
  # that test/waiters_storm_test.exs draws its calls from.

  @modules [
    Glider,
    Glider.Changes,
    Glider.Check,
    Glider.Structure,
    Glider.Context,
    Glider.Replication,
    Glider.Replicator,
    Glider.Telemetry,
    Glider.OpenTelemetry,
    Glider.Query
  ]

  # Exports that touch no handle (or only a cursor, or only a URL).
  @no_handle [
    {Glider, :open, 0},
    {Glider, :open, 1},
    {Glider, :open, 2},
    {Glider, :legacy, 1},
    {Glider, :migrate, 1},
    {Glider, :memory_budget, 0},
    {Glider, :resize_cache, 1},
    {Glider, :version, 0},
    {Glider, :wait, 1},
    {Glider, :to_bytes, 1},
    {Glider, :cursor_next, 1},
    {Glider, :cursor_close, 1},
    {Glider.Replication, :generations, 1},
    {Glider.Replication, :generations, 2},
    {Glider.Replication, :listing, 2},
    {Glider.Replication, :listing, 3},
    {Glider.Replication, :restore, 2},
    {Glider.Replication, :restore, 3},
    {Glider.Replicator, :child_spec, 1},
    {Glider.Replicator, :code_change, 3},
    {Glider.Replicator, :handle_call, 3},
    {Glider.Replicator, :handle_cast, 2},
    {Glider.Replicator, :handle_info, 2},
    {Glider.Replicator, :init, 1},
    {Glider.Replicator, :terminate, 2},
    {Glider.Replicator, :start_link, 1},
    {Glider.Telemetry, :snapshot, 0},
    {Glider.Telemetry, :flush_exporter, 0},
    {Glider.Telemetry, :measurements, 1},
    {Glider.Telemetry, :stop_metadata, 3},
    {Glider.Telemetry, :prometheus, 0},
    {Glider.Telemetry, :otlp_metrics, 0},
    {Glider.Telemetry, :start_exporter, 0},
    {Glider.Telemetry, :start_exporter, 1},
    {Glider.OpenTelemetry, :handle_event, 4},
    {Glider.OpenTelemetry, :setup, 0},
    {Glider.OpenTelemetry, :setup, 1},
    {Glider.OpenTelemetry, :teardown, 0}
  ]

  # One call for each export that touches a handle; `c` is the context:
  # `db`, `dir` (a directory), `jsonl` (a file to import), `replicator`.
  def calls do
    q = "MATCH (n:N) RETURN count(n)"

    %{
      {Glider, :all, 2} => fn c -> Glider.all(c.db, q) end,
      {Glider, :all, 3} => fn c -> Glider.all(c.db, q, []) end,
      {Glider, :checkpoint, 1} => fn c -> Glider.checkpoint(c.db) end,
      {Glider, :close, 1} => fn c -> Glider.close(c.spare) end,
      {Glider, :create_extension, 2} => fn c -> Glider.create_extension(c.db, "check") end,
      {Glider, :cursor, 2} => fn c -> Glider.cursor(c.db, q) end,
      {Glider, :cursor, 3} => fn c -> Glider.cursor(c.db, q, []) end,
      {Glider, :cursor, 4} => fn c -> Glider.cursor(c.db, q, [], wait: 60_000) end,
      {Glider, :drop_extension, 2} => fn c -> Glider.drop_extension(c.db, "vector") end,
      {Glider, :expand, 2} => fn c -> Glider.expand(c.db, 1) end,
      {Glider, :expand, 3} => fn c -> Glider.expand(c.db, 1, limit: 5) end,
      {Glider, :export_file, 2} => fn c ->
        Glider.export_file(c.db, Path.join(c.dir, "x#{System.unique_integer([:positive])}.jsonl"))
      end,
      {Glider, :export_jsonl, 1} => fn c -> Glider.export_jsonl(c.db) end,
      {Glider, :extensions, 1} => fn c -> Glider.extensions(c.db) end,
      {Glider, :generation, 1} => fn c -> Glider.generation(c.db) end,
      {Glider, :generation, 2} => fn c -> Glider.generation(c.db, []) end,
      {Glider, :graph, 2} => fn c -> Glider.graph(c.db, "MATCH (n:N) RETURN n LIMIT 2") end,
      {Glider, :graph, 3} => fn c -> Glider.graph(c.db, "MATCH (n:N) RETURN n LIMIT 2", []) end,
      {Glider, :health, 1} => fn c -> Glider.health(c.db) end,
      {Glider, :health, 2} => fn c -> Glider.health(c.db, changes: false) end,
      {Glider, :import_file, 2} => fn c -> Glider.import_file(c.db, c.jsonl) end,
      {Glider, :import_file, 3} => fn c ->
        Glider.import_file(c.db, c.jsonl, max_record_bytes: 4096)
      end,
      {Glider, :import_jsonl, 2} => fn c ->
        Glider.import_jsonl(c.db, ~s({"type":"node","id":1,"labels":["J"],"props":{}}))
      end,
      {Glider, :in_transaction?, 1} => fn c -> Glider.in_transaction?(c.db) end,
      {Glider, :one, 2} => fn c -> Glider.one(c.db, q) end,
      {Glider, :one, 3} => fn c -> Glider.one(c.db, q, []) end,
      {Glider, :poll_replication, 1} => fn c -> Glider.poll_replication(c.db) end,
      {Glider, :query, 2} => fn c -> Glider.query(c.db, q) end,
      {Glider, :query, 3} => fn c -> Glider.query(c.db, "BAD STATEMENT", []) end,
      {Glider, :query, 4} => fn c -> Glider.query(c.db, q, [], max_rows: 5) end,
      {Glider, :query!, 2} => fn c -> Glider.query!(c.db, "BAD STATEMENT") end,
      {Glider, :query!, 3} => fn c -> Glider.query!(c.db, q, []) end,
      {Glider, :revision, 1} => fn c -> Glider.revision(c.db) end,
      {Glider, :revision, 2} => fn c -> Glider.revision(c.db, []) end,
      {Glider, :rollback, 1} => fn c -> Glider.rollback(c.db) end,
      {Glider, :rollback, 2} => fn c -> Glider.rollback(c.db, :x) end,
      {Glider, :run, 2} => fn c -> Glider.run(c.db, "CREATE (:R)") end,
      {Glider, :run, 3} => fn c -> Glider.run(c.db, "CREATE (:R {v: $v})", v: 1) end,
      {Glider, :run!, 2} => fn c -> Glider.run!(c.db, "CREATE (:R)") end,
      {Glider, :run!, 3} => fn c -> Glider.run!(c.db, "BAD STATEMENT", []) end,
      {Glider, :schema, 1} => fn c -> Glider.schema(c.db) end,
      {Glider, :stats, 1} => fn c -> Glider.stats(c.db) end,
      {Glider, :stream, 2} => fn c -> c.db |> Glider.stream(q) |> Enum.to_list() end,
      {Glider, :stream, 3} => fn c -> c.db |> Glider.stream(q, []) |> Enum.to_list() end,
      {Glider, :stream, 4} => fn c ->
        c.db |> Glider.stream(q, [], max_rows: 1) |> Enum.to_list()
      end,
      {Glider, :transaction, 2} => fn c ->
        Glider.transaction(c.db, fn -> Glider.run!(c.db, "CREATE (:TX)") end)
      end,
      {Glider, :transaction, 3} => fn c ->
        Glider.transaction(c.db, fn -> raise "inside" end, wait: 60_000)
      end,
      {Glider, :write_batch, 2} => fn c -> Glider.write_batch(c.db, [{"CREATE (:B)", %{}}]) end,
      {Glider.Changes, :cap, 2} => fn c -> Glider.Changes.cap(c.db, 100_000) end,
      {Glider.Changes, :cap, 3} => fn c -> Glider.Changes.cap(c.db, 100_000, []) end,
      {Glider.Changes, :install, 1} => fn c -> Glider.Changes.install(c.db) end,
      {Glider.Changes, :install, 2} => fn c -> Glider.Changes.install(c.db, cap: 100_000) end,
      {Glider.Changes, :release, 2} => fn c -> Glider.Changes.release(c.db, 0) end,
      {Glider.Changes, :release, 3} => fn c -> Glider.Changes.release(c.db, 0, limit: 1) end,
      {Glider.Changes, :since, 2} => fn c -> Glider.Changes.since(c.db, 0) end,
      {Glider.Changes, :since, 3} => fn c -> Glider.Changes.since(c.db, c.rev, limit: 1) end,
      {Glider.Changes, :status, 1} => fn c -> Glider.Changes.status(c.db) end,
      {Glider.Changes, :status, 2} => fn c -> Glider.Changes.status(c.db, []) end,
      {Glider.Changes, :stream, 2} => fn c ->
        with {:ok, a} <- Glider.Changes.stream(c.db, c.rev), do: Enum.to_list(a)
      end,
      {Glider.Changes, :stream, 3} => fn c ->
        with {:ok, a} <- Glider.Changes.stream(c.db, c.rev, limit: 1), do: Enum.to_list(a)
      end,
      {Glider.Check, :install, 1} => fn c -> Glider.Check.install(c.db) end,
      {Glider.Check, :install, 2} => fn c -> Glider.Check.install(c.db, []) end,
      {Glider.Check, :run, 1} => fn c -> Glider.Check.run(c.db) end,
      {Glider.Check, :run, 2} => fn c -> Glider.Check.run(c.db, limit: 2) end,
      {Glider.Check, :stream, 1} => fn c ->
        with {:ok, a} <- Glider.Check.stream(c.db), do: Enum.to_list(a)
      end,
      {Glider.Check, :stream, 2} => fn c ->
        with {:ok, a} <- Glider.Check.stream(c.db, limit: 5), do: Enum.to_list(a)
      end,
      {Glider.Structure, :classes, 1} => fn c -> Glider.Structure.classes(c.db) end,
      {Glider.Structure, :classes, 2} => fn c ->
        Glider.Structure.classes(c.db, by: :colors, colors: "c")
      end,
      {Glider.Structure, :colors, 1} => fn c -> Glider.Structure.colors(c.db) end,
      {Glider.Structure, :colors, 2} => fn c -> Glider.Structure.colors(c.db, limit: 5) end,
      {Glider.Structure, :compact, 3} => fn c -> Glider.Structure.compact(c.db, [1, 2], "d") end,
      {Glider.Structure, :compact, 4} => fn c ->
        Glider.Structure.compact(c.db, [1, 2], "d", fresh: :require)
      end,
      {Glider.Structure, :dictionaries, 1} => fn c -> Glider.Structure.dictionaries(c.db) end,
      {Glider.Structure, :dictionaries, 2} => fn c -> Glider.Structure.dictionaries(c.db, []) end,
      {Glider.Structure, :dictionary_text, 2} => fn c ->
        Glider.Structure.dictionary_text(c.db, "d")
      end,
      {Glider.Structure, :dictionary_text, 3} => fn c ->
        Glider.Structure.dictionary_text(c.db, "nope", [])
      end,
      {Glider.Structure, :drop, 2} => fn c -> Glider.Structure.drop(c.db, "nope") end,
      {Glider.Structure, :drop, 3} => fn c -> Glider.Structure.drop(c.db, "nope", []) end,
      {Glider.Structure, :drop_dictionary, 2} => fn c ->
        Glider.Structure.drop_dictionary(c.db, "nope")
      end,
      {Glider.Structure, :drop_dictionary, 3} => fn c ->
        Glider.Structure.drop_dictionary(c.db, "nope", [])
      end,
      {Glider.Structure, :expand, 2} => fn c -> Glider.Structure.expand(c.db, "chain:1") end,
      {Glider.Structure, :expand, 3} => fn c -> Glider.Structure.expand(c.db, "nope", root: 1) end,
      {Glider.Structure, :install, 1} => fn c -> Glider.Structure.install(c.db) end,
      {Glider.Structure, :install, 2} => fn c -> Glider.Structure.install(c.db, []) end,
      {Glider.Structure, :paths, 1} => fn c -> Glider.Structure.paths(c.db) end,
      {Glider.Structure, :paths, 2} => fn c -> Glider.Structure.paths(c.db, types: ["H"]) end,
      {Glider.Structure, :plan, 1} => fn c -> Glider.Structure.plan(c.db) end,
      {Glider.Structure, :plan, 2} => fn c ->
        Glider.Structure.plan(c.db, dictionary: "d", nodes: [1])
      end,
      {Glider.Structure, :read, 2} => fn c -> Glider.Structure.read(c.db, "c") end,
      {Glider.Structure, :read, 3} => fn c ->
        Glider.Structure.read(c.db, "c", fresh: :require)
      end,
      {Glider.Structure, :stored, 1} => fn c -> Glider.Structure.stored(c.db) end,
      {Glider.Structure, :stored, 2} => fn c -> Glider.Structure.stored(c.db, []) end,
      {Glider.Structure, :stream, 2} => fn c ->
        with {:ok, a} <- Glider.Structure.stream(c.db, :colors), do: Enum.to_list(a)
      end,
      {Glider.Structure, :stream, 3} => fn c ->
        with {:ok, a} <- Glider.Structure.stream(c.db, {:read, "c"}, limit: 3),
             do: Enum.to_list(a)
      end,
      {Glider.Structure, :templates, 1} => fn c -> Glider.Structure.templates(c.db) end,
      {Glider.Structure, :templates, 2} => fn c ->
        Glider.Structure.templates(c.db, types: ["H"])
      end,
      {Glider.Context, :index, 1} => fn c -> Glider.Context.index(c.db) end,
      {Glider.Context, :index, 2} => fn c -> Glider.Context.index(c.db, []) end,
      {Glider.Context, :install, 1} => fn c -> Glider.Context.install(c.db) end,
      {Glider.Context, :paths, 3} => fn c -> Glider.Context.paths(c.db, 1, 2) end,
      {Glider.Context, :paths, 4} => fn c -> Glider.Context.paths(c.db, 1, 2, []) end,
      {Glider.Context, :retrieve, 2} => fn c -> Glider.Context.retrieve(c.db, query: "node") end,
      {Glider.Context, :schema, 1} => fn c -> Glider.Context.schema(c.db) end,
      {Glider.Context, :schema, 2} => fn c -> Glider.Context.schema(c.db, []) end,
      {Glider.Context, :search, 2} => fn c -> Glider.Context.search(c.db, "node") end,
      {Glider.Context, :search, 3} => fn c -> Glider.Context.search(c.db, "node", []) end,
      {Glider.Context, :tokens, 2} => fn c -> Glider.Context.tokens(c.db, "a few words") end,
      {Glider.Context, :unindex, 1} => fn c -> Glider.Context.unindex(c.db) end,
      {Glider.Replication, :enforce_retention, 2} => fn c ->
        Glider.Replication.enforce_retention(c.db, c.remote)
      end,
      {Glider.Replication, :enforce_retention, 3} => fn c ->
        Glider.Replication.enforce_retention(c.db, c.remote, [])
      end,
      {Glider.Replication, :lag, 2} => fn c -> Glider.Replication.lag(c.db, c.remote) end,
      {Glider.Replication, :lag, 3} => fn c -> Glider.Replication.lag(c.db, c.remote, []) end,
      {Glider.Replication, :sync, 2} => fn c -> Glider.Replication.sync(c.db, c.remote) end,
      {Glider.Replication, :sync, 3} => fn c -> Glider.Replication.sync(c.db, c.remote, []) end,
      {Glider.Replicator, :status, 1} => fn c -> Glider.Replicator.status(c.replicator) end,
      {Glider.Replicator, :sync_now, 1} => fn c -> Glider.Replicator.sync_now(c.replicator) end,
      {Glider.Replicator, :sync_now, 2} => fn c ->
        Glider.Replicator.sync_now(c.replicator, [])
      end,
      {Glider.Telemetry, :emit_db_metrics, 1} => fn c ->
        Glider.Telemetry.emit_db_metrics(c.db)
      end,
      {Glider.Telemetry, :metrics, 1} => fn c -> Glider.Telemetry.metrics(c.db) end,
      {Glider.Telemetry, :otlp_metrics, 1} => fn c -> Glider.Telemetry.otlp_metrics(c.db) end,
      {Glider.Telemetry, :otlp_metrics, 2} => fn c -> Glider.Telemetry.otlp_metrics(c.db, "s") end,
      {Glider.Telemetry, :prometheus, 1} => fn c -> Glider.Telemetry.prometheus(c.db) end
    }
  end

  def exports do
    for m <- @modules,
        {f, a} <- m.__info__(:functions),
        not String.starts_with?(Atom.to_string(f), "__"),
        not (m == Glider.Query),
        do: {m, f, a}
  end

  def no_handle, do: @no_handle

  def fixture(dir, size) do
    {:ok, db} = Glider.open(log: true)
    {:ok, spare} = Glider.open()

    for i <- 1..size,
        do: Glider.run!(db, "CREATE (:N {i: $i, name: 'node'})-[:H]->(:M {i: $i})", i: i)

    :ok = Glider.Structure.install(db)
    :ok = Glider.Changes.install(db)
    :ok = Glider.Context.install(db)
    {:ok, rev} = Glider.revision(db)
    Glider.run!(db, "CREATE (:Later)")
    {:ok, _} = Glider.Structure.colors(db, store: "c")
    {:ok, _} = Glider.Structure.plan(db, types: ["H"], store: "d")
    jsonl = Path.join(dir, "in.jsonl")
    File.write!(jsonl, ~s({"type":"node","id":1,"labels":["J"],"props":{}}\n))
    remote = Path.join(dir, "remote#{System.unique_integer([:positive])}")
    {:ok, replicator} = Glider.Replicator.start_link(db: db, url: remote, interval: 3_600_000)

    %{
      db: db,
      spare: spare,
      dir: dir,
      jsonl: jsonl,
      rev: rev,
      remote: remote,
      replicator: replicator
    }
  end
end
