defmodule Glider do
  @moduledoc ~S"""
  Elixir bindings for glider, an embeddable property-graph database with
  built-in graph algorithms.

  The engine is linked into the BEAM as a NIF. There is no server, no port
  process and no socket — a query is a function call.

      {:ok, db} = Glider.open()

      {:ok, _} =
        Glider.run(db, "CREATE (a:Person {name:\"Ada\"})-[:KNOWS]->(b:Person {name:\"Bob\"})")

      {:ok, r} = Glider.query(db, "MATCH (a)-[r:KNOWS]->(b) RETURN a, r, b")

      [%Glider.Node{props: %{"name" => "Ada"}}, %Glider.Rel{type: "KNOWS"}, _] = hd(r.rows)

  ### Writing queries in Elixir source

  Prefer a plain string, or a heredoc sigil. Do not reach for the bracket
  sigils: Elixir nests paired delimiters, so `~S[...]` and `~S(...)` both fail
  to parse on ordinary Cypher such as `-[:KNOWS]->(b)`. Use the uppercase `~S`
  form rather than `~s` so that a literal `#{...}` inside a query is not read
  as interpolation.

  ## Parameters

  Pass values as `$name` parameters rather than splicing them into the string.
  They are substituted as literals, so a value can never change the query's
  shape:

      Glider.query(db, "MATCH (p:Person {email: $email}) RETURN p", email: email)

  ## Composable queries

  `Glider.Query` builds queries Ecto-style, with `^` pinning Elixir values as
  parameters:

      import Glider.Query

      match("(p:Person)-[:KNOWS]->(f:Person)")
      |> where(p.email == ^email and f.age >= ^min_age)
      |> return(name: f.name, age: f.age)
      |> order_by(desc: f.age)
      |> limit(10)
      |> Glider.all(db)
      #=> [%{name: "Bob", age: 41}, ...]

  ## Transactions

  Outside a transaction every statement commits on its own. `transaction/2`
  groups them, and belongs to the calling process: other processes using the
  same handle wait until it finishes.

      Glider.transaction(db, fn ->
        Glider.run!(db, "CREATE (:Account {id: $id})", id: 1)
        Glider.run!(db, "CREATE (:Account {id: $id})", id: 2)
      end)

  ## Concurrency

  A handle is safe to share between processes, but calls against one handle are
  **serialised**. A call that finds the handle taken (another process's
  transaction, or another call running) waits in line in `receive`, holding
  no scheduler, and is served in the order it came; a wait for another
  process's transaction gives up after 60 s (`config :glider_ex,
  transaction_wait:`). If you want a single writer with a supervised
  lifecycle, put the handle in a `GenServer` and call through it.

  All potentially slow work (queries, algorithms, opening a file, import,
  export, checkpoints) runs on a dirty scheduler, so a long-running PageRank
  will not stall the VM.

  ## Persistence

  `open/0` gives a throwaway in-memory graph. `open/2` opens or creates a paged
  database file, which may grow far beyond RAM; memory stays near the page
  cache size:

      {:ok, db} = Glider.open("social.gldb")
      {:ok, db} = Glider.open("social.gldb", sync: :always, cache_size: "256M")

  Durability modes are `:always` (survives power loss), `:normal` (the default;
  survives process death) and `:off` (buffered, for bulk load).

  ## Telemetry

  Queries, transactions, checkpoints, imports and exports emit `:telemetry`
  span events (`[:glider, :query, :start | :stop | :exception]` and so on),
  carrying the engine's own report — rows, pages read, cache hits — as
  measurements. `Glider.OpenTelemetry.setup/1` turns them into OpenTelemetry
  spans; `Glider.Telemetry` has the event catalogue, engine counters,
  Prometheus and OTLP renderers, and per-database metrics.

  ## Query language

  A Cypher-flavoured subset. Two divergences catch people out:

    * `RETURN` requires a `MATCH` — there is no bare `RETURN 1`.
    * `count()` over zero matches yields **zero rows**, not one row holding `0`.
      Use `stats/1` when you want a count that is always present.
  """

  import Bitwise

  alias Glider.{Native, Node, Query, Rel, Result}

  @typedoc "A property value. glider's values are flat — no nested maps."
  @type prop :: nil | boolean() | integer() | float() | String.t() | [prop()]

  @typedoc "One cell of a result row."
  @type cell :: prop() | Node.t() | Rel.t()

  @typedoc "An open graph. Opaque."
  @opaque db :: reference()

  @type sync :: :always | :normal | :off

  @typedoc "`$name` parameters, as a keyword list or a map with atom or string keys."
  @type params :: keyword() | %{optional(atom() | String.t()) => prop()}

  @typedoc "A query string or a `Glider.Query` built with the query DSL."
  @type queryable :: String.t() | Query.t()

  @typedoc """
  A size in bytes: an integer, or a string with a K, M, G or T suffix
  (binary multiples, as the glider CLI takes them).
  """
  @type size :: non_neg_integer() | String.t()

  @doc """
  Open a throwaway in-memory graph.

  Options:

    * `:max_memory` - the most memory the graph may use (a `t:size/0`).
      Past it, writes fail cleanly and roll back. Defaults to physical RAM.
    * `:log` - `true` to keep the graph's log in memory, so that it can be
      replicated (`Glider.Replication.sync/3` given the handle). A graph
      without one pays nothing for it, and cannot be replicated.
    * `:log_cap` - with `:log`, the most committed log kept before it has
      been shipped (a `t:size/0`, default 64M). Past it the log is dropped
      and the next pass takes a new base: no data is lost, only that
      stretch's point-in-time restores.
  """
  @spec open(keyword()) :: {:ok, db()} | {:error, String.t()}
  def open(opts \\ [])

  def open(opts) when is_list(opts) do
    Native.open_memory(
      bytes(Keyword.get(opts, :max_memory, 0)),
      Keyword.get(opts, :log, false) == true,
      bytes(Keyword.get(opts, :log_cap, 0))
    )
  end

  def open(path) when is_binary(path), do: open(path, [])

  @doc """
  Open or create a database file.

  Options:

    * `:sync` - `:always`, `:normal` (default) or `:off`.
    * `:cache_size` - per-database cache ceiling, within the shared process
      cache budget. Defaults to the process cache budget.
    * `:hot_size` - how much of that cache to keep for the pages used most
      often, which scans and other databases then leave alone; at most half
      the cache. The hot page list is kept beside the file (`<path>-hot`)
      and loaded at the next open, before `open/2` returns, so a database
      opened again, or restored from a replica, starts warm. Default `0`:
      no hot set, and nothing written or read. See glider's `docs/HOT.md`.
    * `:work_mem` - memory algorithms may use before spilling to disk
      (default at most 32 MiB, admitted from the shared workspace).
    * `:checkpoint` - fold the write-ahead log into the pages after this much
      log (default 256M), or `:off`.

  A bare sync atom is accepted in place of the options: `open(path, :always)`.

  Returns `{:error, reason}` if the file is locked by another writer, or is not
  a glider database.
  """
  @spec open(Path.t(), keyword() | sync()) :: {:ok, db()} | {:error, String.t()}
  def open(path, sync) when is_binary(path) and sync in [:always, :normal, :off],
    do: open(path, sync: sync)

  def open(path, opts) when is_binary(path) and is_list(opts) do
    sync = Keyword.get(opts, :sync, :normal)

    unless sync in [:always, :normal, :off] do
      raise ArgumentError, "unknown :sync mode #{inspect(sync)}"
    end

    checkpoint =
      case Keyword.get(opts, :checkpoint, 0) do
        :off -> 0xFFFF_FFFF_FFFF_FFFF
        size -> bytes(size)
      end

    Native.open_file(
      path,
      sync,
      bytes(Keyword.get(opts, :cache_size, 0)),
      bytes(Keyword.get(opts, :work_mem, 0)),
      checkpoint,
      bytes(Keyword.get(opts, :hot_size, 0))
    )
  end

  @doc """
  Whether `path` holds a database in glider's legacy log format, which the
  paged engine refuses to open until it is migrated. Returns the format's
  name, or `nil` for a paged database, a missing file, or a file that is not
  glider's.
  """
  @spec legacy(Path.t()) :: String.t() | nil
  def legacy(path) when is_binary(path), do: Native.legacy_kind(path)

  @doc """
  Convert a legacy log-format database into a paged one, in place.

  The new database is built beside the old and swapped in; the original is
  kept as `<path>.legacy.bak`. Returns how many nodes and edges were copied.
  Nothing may have the file open while this runs.
  """
  @spec migrate(Path.t()) ::
          {:ok, %{nodes: non_neg_integer(), edges: non_neg_integer()}} | {:error, String.t()}
  def migrate(path) when is_binary(path) do
    case Native.migrate(path) do
      {:ok, {nodes, edges}} -> {:ok, %{nodes: nodes, edges: edges}}
      {:error, _} = error -> error
    end
  end

  @doc """
  Run a query.

  `query` is a string or a `Glider.Query`. `params` fill `$name` placeholders;
  a `Glider.Query` carries its own pinned values and may take more here.

  Nodes and relationships come back as `%Glider.Node{}` and `%Glider.Rel{}`;
  everything else as the corresponding Elixir term.
  """
  @spec query(db(), queryable(), params()) :: {:ok, Result.t()} | {:error, String.t()}
  def query(db, query, params \\ [])

  # Query first, so a pipeline can end in `|> Glider.query(db)`.
  def query(%Query{} = q, db, params) when is_reference(db), do: query(db, q, params)

  def query(db, %Query{} = q, params) do
    {cypher, own} = Query.to_cypher(q)
    query(db, cypher, Map.merge(own, stringify(params)))
  end

  def query(db, q, params) when is_binary(q) do
    with :ok <- not_compact(db, q), do: run_query(db, q, params)
  end

  defp run_query(db, q, params) do
    params = Map.to_list(stringify(params))
    meta = %{db: db, query: q}

    :telemetry.span([:glider, :query], meta, fn ->
      case Glider.Turn.call(db, fn -> Native.query(db, q, params) end) do
        {:ok, {map, op}} ->
          {{:ok, to_result(map)}, Glider.Telemetry.measurements(op),
           Glider.Telemetry.stop_metadata(meta, op, :ok)}

        {:error, {reason, op}} ->
          {{:error, reason}, Glider.Telemetry.measurements(op),
           meta |> Glider.Telemetry.stop_metadata(op, :error) |> Map.put(:error, reason)}
      end
    end)
  end

  @doc """
  Query with explicit result caps and optional graph projection.

  Options: `:max_rows` (10,000), `:max_bytes` (8 MiB), `:graph` (false).
  Exceeding a cap returns an error; use `stream/4` to consume larger results.
  Native work_mem and the shared process workspace remain upper bounds.

  The statement's own budget: `:max_millis` (how long matching may run) and
  `:max_steps` (how many bindings it may try). Past either, the statement
  stops with `{:error, "statement stopped: …"}` and the database is released;
  without them it runs to its end, which nothing can interrupt. The budget
  covers the statement from when it starts: time spent waiting for the
  handle (behind another process's transaction or other calls) does not
  count against `:max_millis`.

  `:wait` (milliseconds) bounds that wait instead: a call still waiting for
  its turn after it returns `{:error, "timed out waiting for another
  process's transaction"}` and has left the line. Without it, a wait for
  another process's transaction ends after 60 s (`config :glider_ex,
  transaction_wait:`) and a wait behind running calls has no limit.
  """
  def query(db, %Query{} = q, params, opts) do
    {cypher, own} = Query.to_cypher(q)
    query(db, cypher, Map.merge(own, stringify(params)), opts)
  end

  def query(db, q, params, opts) when is_binary(q) and is_list(opts) do
    with :ok <- not_compact(db, q),
         {:ok, result} <-
           Glider.Turn.call(
             db,
             fn ->
               Native.query_bounded(
                 db,
                 q,
                 Map.to_list(stringify(params)),
                 Keyword.get(opts, :max_rows, 10_000),
                 bytes(Keyword.get(opts, :max_bytes, 8 <<< 20)),
                 Keyword.get(opts, :graph, false),
                 {budget(opts, :max_millis), budget(opts, :max_steps)},
                 false
               )
             end,
             wait(opts)
           ) do
      {:ok, to_result(result)}
    end
  end

  @doc """
  Process-wide cgroup budget and live cache/workspace usage, all in bytes.

  Also what the native allocator holds for the process (`nil` where it is not
  glibc): `native_used_bytes` (allocated: the page cache and every native
  buffer outside the pools), `native_free_bytes` (freed and kept for reuse;
  Glider trims it back to the OS past an eighth of the workspace, and glibc
  still counts the trimmed pages here), `native_held_bytes` (the address
  space it has in all) and `native_released_bytes` (given back by Glider's
  trims so far). A governor counting the process's memory counts
  `native_used_bytes`, not the pools alone.
  """
  def memory_budget, do: Native.memory_budget()

  @doc "Shrink or restore the shared cache within its boot budget; returns retained bytes."
  def resize_cache(size), do: Native.resize_cache(bytes(size))

  @doc """
  Open a disk-spooled read cursor. Options: `:max_rows` (1,000 per batch) and
  `:max_bytes` (1 MiB per batch). Values are captured at open. Sorting,
  aggregation and DISTINCT must fit work_mem; plain RETURN streams to disk.
  The cursor releases the database lock before returning. Close after use.
  `:max_millis` and `:max_steps` budget the statement as in `query/4`: the
  open fails, releasing the database, once the budget is spent.
  """
  def cursor(db, q, params \\ [], opts \\ []) do
    params = Map.to_list(stringify(params))

    Glider.Turn.call(
      db,
      fn ->
        Native.cursor_open(
          db,
          q,
          params,
          Keyword.get(opts, :max_rows, 1000),
          bytes(Keyword.get(opts, :max_bytes, 1 <<< 20)),
          budget(opts, :max_millis),
          budget(opts, :max_steps)
        )
      end,
      wait(opts)
    )
  end

  @doc false
  # How long a call is willing to wait for its turn: `wait: ms`, or nil for
  # the default (see "Concurrency" in the README).
  def wait(opts) do
    case Keyword.get(opts, :wait) do
      nil ->
        nil

      n when is_integer(n) and n >= 0 ->
        n

      other ->
        raise ArgumentError, "wait must be a whole number of milliseconds, got: #{inspect(other)}"
    end
  end

  # 0 is "no budget" to the NIF
  defp budget(opts, key) do
    case Keyword.get(opts, key) do
      n when is_integer(n) and n > 0 -> n
      nil -> 0
      other -> raise ArgumentError, "#{key} must be a positive integer, got: #{inspect(other)}"
    end
  end

  @doc "Fetch one capped cursor batch as `{:ok, {result, done?}}`."
  def cursor_next(cursor) do
    with {:ok, {result, done?}} <- Native.cursor_next(cursor) do
      {:ok, {to_result(result), done?}}
    end
  end

  @doc "Close a cursor and remove its spool. Idempotent; GC also closes abandoned cursors."
  def cursor_close(cursor), do: Native.cursor_close(cursor)

  @doc """
  Enumerate capped result batches. The cursor is closed on completion, error
  or early halt. No full result list is retained by the stream.
  """
  def stream(db, q, params \\ [], opts \\ []) do
    Stream.resource(
      fn ->
        case cursor(db, q, params, opts) do
          {:ok, cursor} -> {:active, cursor}
          {:error, reason} -> raise Glider.Error, message: reason, query: q
        end
      end,
      fn
        {:done, cursor} ->
          {:halt, {:done, cursor}}

        {:active, cursor} ->
          case cursor_next(cursor) do
            {:ok, {batch, true}} -> {[batch], {:done, cursor}}
            {:ok, {batch, false}} -> {[batch], {:active, cursor}}
            {:error, reason} -> raise Glider.Error, message: reason, query: q
          end
      end,
      fn {_, cursor} -> cursor_close(cursor) end
    )
  end

  @doc "Stream JSONL to a new server-side file; refuses to overwrite an existing file."
  def export_file(db, path), do: Glider.Turn.call(db, fn -> Native.export_file(db, path) end)

  @doc """
  Stream JSONL from a server-side file. Keys and ids are remapped on disk.
  `:max_record_bytes` defaults to 1 MiB, bounded by work_mem. Each 1,000-op
  slice commits atomically; an error rolls back the current slice.

  Refused inside `transaction/2` (it commits on its own, which would commit
  the transaction's pending writes), before anything is sent: the error
  says so, and the transaction carries on.
  """
  def import_file(db, path, opts \\ []) do
    with :ok <- outside_transaction(db, "Glider.import_file/3"),
         do: do_import_file(db, path, opts)
  end

  defp do_import_file(db, path, opts) do
    max = bytes(Keyword.get(opts, :max_record_bytes, 1 <<< 20))

    case Glider.Turn.call(db, fn -> Native.import_file(db, path, max) end) do
      {:ok, {nodes, edges}} -> {:ok, %{nodes: nodes, edges: edges}}
      {:error, _} = error -> error
    end
  end

  @doc """
  Apply one atomic slice of at most 1,000 `{cypher, params}` writes. One native
  call and one commit per slice. Errors roll back the whole slice. Call between
  slices to allow queries through; explicit transaction controls are rejected.

  Refused inside `transaction/2`, where it would commit on its own, before
  anything is sent: the error says so and the transaction carries on. Run
  it before or after.
  """
  def write_batch(db, statements) when is_list(statements) and length(statements) <= 1000 do
    with :ok <- outside_transaction(db, "Glider.write_batch/2") do
      statements =
        Enum.map(statements, fn {q, params} -> {q, Map.to_list(stringify(params))} end)

      Glider.Turn.call(db, fn -> Native.write_batch(db, statements) end)
    end
  end

  # COMPACT commits on its own, like the imports: the same rule.
  defp not_compact(db, q) do
    if q =~ ~r/\A\s*COMPACT\s*;?\s*\z/i,
      do: outside_transaction(db, "COMPACT"),
      else: :ok
  end

  # What commits on its own cannot run inside transaction/2: refused here,
  # before the engine sees it, so the caller's transaction carries on.
  defp outside_transaction(db, what) do
    if Native.in_transaction(db) do
      {:error,
       "#{what} commits on its own, so it cannot run inside Glider.transaction/2 " <>
         "(it would commit the transaction's pending writes); run it before the transaction " <>
         "begins or after it returns. The transaction is left as it was."}
    else
      :ok
    end
  end

  @doc """
  Run a query, raising `Glider.Error` on failure.
  """
  @spec query!(db(), queryable(), params()) :: Result.t()
  def query!(db, q, params \\ [])
  def query!(%Query{} = q, db, params) when is_reference(db), do: query!(db, q, params)

  def query!(db, q, params) do
    case query(db, q, params) do
      {:ok, r} -> r
      {:error, reason} -> raise Glider.Error, message: reason, query: describe(q)
    end
  end

  @doc """
  Run a statement for its effect, returning how many entities it touched.

      {:ok, 3} = Glider.run(db, "CREATE (:A)-[:R]->(:B)")
  """
  @spec run(db(), queryable(), params()) :: {:ok, non_neg_integer()} | {:error, String.t()}
  def run(db, q, params \\ [])
  def run(%Query{} = q, db, params) when is_reference(db), do: run(db, q, params)

  def run(db, q, params) do
    with {:ok, r} <- query(db, q, params), do: {:ok, r.touched}
  end

  @doc "Like `run/3`, raising `Glider.Error` on failure."
  @spec run!(db(), queryable(), params()) :: non_neg_integer()
  def run!(db, q, params \\ [])
  def run!(%Query{} = q, db, params) when is_reference(db), do: run!(db, q, params)
  def run!(db, q, params), do: query!(db, q, params).touched

  @doc """
  The rows of a query, shaped by its `RETURN`.

  For a `Glider.Query`, rows take the shape its `return/2` asked for: a single
  expression gives a list of values, a keyword list gives maps, a list gives
  lists. A query string gives lists, one per row.

      Glider.all(db, "MATCH (p:Person) RETURN p.name")
      #=> [["Ada"], ["Bob"]]
  """
  @spec all(db(), queryable(), params()) :: [term()]
  def all(db, q, params \\ [])
  def all(%Query{} = q, db, params) when is_reference(db), do: all(db, q, params)

  def all(db, q, params) do
    r = query!(db, q, params)
    Enum.map(r.rows, &shape_row(q, &1))
  end

  @doc """
  The single row of a query, `nil` when there is none. Raises if there are
  several.
  """
  @spec one(db(), queryable(), params()) :: term() | nil
  def one(db, q, params \\ [])
  def one(%Query{} = q, db, params) when is_reference(db), do: one(db, q, params)

  def one(db, q, params) do
    case all(db, q, params) do
      [] ->
        nil

      [row] ->
        row

      rows ->
        raise Glider.Error,
          message: "expected at most one row, got #{length(rows)}",
          query: describe(q)
    end
  end

  @doc "Just the drawable `%{nodes: [...], edges: [...]}` projection of a query."
  @spec graph(db(), queryable(), params()) :: {:ok, map()} | {:error, String.t()}
  def graph(db, q, params \\ [])
  def graph(%Query{} = q, db, params) when is_reference(db), do: graph(db, q, params)

  def graph(db, q, params) do
    with {:ok, r} <- query(db, q, params, graph: true), do: {:ok, r.graph}
  end

  @doc """
  Run `fun` inside a transaction owned by the calling process.

  Commits and returns `{:ok, result}` if `fun` returns normally. Rolls back if
  it raises, throws or exits (and re-raises), or if it calls `rollback/2`
  (returning `{:error, value}`). A statement that fails inside the transaction
  aborts it: the engine rolls it back, every later statement in it is
  refused naming the first failure, and `transaction/2` returns
  `{:error, "nothing was committed: ... (<the first failure>)"}`, never
  `{:ok, _}`. The read-only wrappers (`Glider.Changes.since/3`,
  `Glider.Check.run/2`, the reads of `Glider.Structure`, `health/2`) do not
  abort it when they are refused or stopped, and an answer that is data (a
  question the change journal cannot answer, a stale kept record under
  `fresh: :require`) is not a failure at all.

  While it is open, other processes' calls on `db` wait in line (in
  `receive`, holding no scheduler) and are served in the order they came
  once it ends; one still waiting after 60 s gets `{:error, "timed out
  waiting for another process's transaction"}`.

  Calling `transaction/2` while the process already holds a transaction on
  `db` runs `fun` inside it, and returns `{:error, "nothing will be
  committed: ... (<the first failure>)"}` when a statement of the
  transaction has failed (in `fun` or before it), never `{:ok, _}`: every
  call that will not commit says so, at every depth.

  Nothing in it commits before it ends. Every operation that commits on its
  own (`checkpoint/1`, `import_jsonl/2`, `import_file/3`, `write_batch/2`,
  and a `COMPACT` statement) is refused inside it by one rule: before
  anything is sent, with an error that names it and says to run it before
  the transaction begins or after it returns, and the transaction carries
  on. (Statement text that commits on its own in another form, which this
  library cannot recognise, is refused by the engine, and that refusal
  aborts the transaction like any failed statement.) The
  engine sees the transaction start (glider's `Graph::begin()`), so one it
  rolled back itself (a failed write hook, a memory graph past
  `:max_memory`) cannot commit in part either.
  """
  @spec transaction(db(), (-> result), keyword()) :: {:ok, result} | {:error, term()}
        when result: term()
  def transaction(db, fun, opts \\ []) when is_function(fun, 0) and is_list(opts) do
    case Keyword.keys(opts) -- [:wait] do
      [] ->
        open_transaction(db, fun, wait(opts))

      bad ->
        {:error, "Glider.transaction/3 has no option #{Enum.map_join(bad, ", ", &inspect/1)}"}
    end
  end

  defp open_transaction(db, fun, wait) do
    if Native.in_transaction(db) do
      result = fun.()

      # Joined to the caller's: if a statement failed, nothing in it will
      # commit, and this call says so as the outermost will.
      case Native.transaction_failure(db) do
        nil ->
          {:ok, result}

        first ->
          {:error,
           "nothing will be committed: the transaction was aborted by an earlier error " <>
             "(#{first}); the outermost transaction/2 rolls it back"}
      end
    else
      # A span around the whole transaction: with Glider.OpenTelemetry its
      # statements become children of it.
      instrument(:transaction, %{db: db}, fn ->
        with {:ok, :ok} <- Glider.Turn.call(db, fn -> Native.begin(db) end, wait),
             do: run_transaction(db, fun)
      end)
    end
  end

  defp run_transaction(db, fun) do
    result =
      try do
        fun.()
      catch
        :throw, {:glider_rollback, ^db, value} ->
          _ = Glider.Turn.call(db, fn -> Native.rollback(db) end)
          throw({:glider_rolled_back, value})

        kind, reason ->
          _ = Glider.Turn.call(db, fn -> Native.rollback(db) end)
          :erlang.raise(kind, reason, __STACKTRACE__)
      end

    case Glider.Turn.call(db, fn -> Native.commit(db) end) do
      {:ok, :ok} -> {:ok, result}
      {:error, reason} -> {:error, reason}
    end
  catch
    :throw, {:glider_rolled_back, value} -> {:error, value}
  end

  @doc """
  Abandon the enclosing `transaction/2`, which then returns `{:error, value}`.
  """
  @spec rollback(db(), term()) :: no_return()
  def rollback(db, value \\ :rollback) do
    unless Native.in_transaction(db) do
      raise Glider.Error, message: "rollback/2 called outside a transaction"
    end

    throw({:glider_rollback, db, value})
  end

  @doc "Whether the calling process holds an open transaction on `db`."
  @spec in_transaction?(db()) :: boolean()
  def in_transaction?(db), do: Native.in_transaction(db)

  @doc """
  Labels, relationship types and indexes, with counts.

      {:ok, %{labels: [%{name: "Person", count: 2}], edge_types: [...], indexes: []}}
  """
  @spec schema(db()) :: {:ok, map()} | {:error, String.t()}
  def schema(db) do
    case Glider.Turn.call(db, fn -> Native.schema(db) end) do
      {:ok, json} -> {:ok, decode_schema(json)}
      {:error, reason} -> {:error, reason}
    end
  end

  @doc "Neighbours of one node, in both directions, capped by `limit`."
  @spec expand(db(), non_neg_integer(), pos_integer()) :: {:ok, map()} | {:error, String.t()}
  def expand(db, id, limit \\ 50) when is_integer(id) and id >= 0 do
    Glider.Turn.call(db, fn -> Native.expand(db, id, limit) end)
  end

  @doc """
  Bulk load JSON Lines. Returns `{:ok, {nodes, edges}}`.

  One JSON object per line:

      {"type":"node","id":1,"labels":["Person"],"props":{"name":"Ada"}}
      {"type":"edge","from":1,"to":2,"label":"KNOWS","props":{}}

  Refused inside `transaction/2` (an import commits on its own), before
  anything is sent: the error says so, and the transaction carries on.
  """
  @spec import_jsonl(db(), String.t()) ::
          {:ok, {non_neg_integer(), non_neg_integer()}} | {:error, String.t()}
  def import_jsonl(db, jsonl) when is_binary(jsonl) do
    with :ok <- outside_transaction(db, "Glider.import_jsonl/2") do
      instrument(:import, %{db: db, bytes: byte_size(jsonl)}, fn ->
        Glider.Turn.call(db, fn -> Native.import_jsonl(db, jsonl) end)
      end)
    end
  end

  @doc "Dump the whole graph as JSON Lines, re-importable by `import_jsonl/2`."
  @spec export_jsonl(db()) :: {:ok, String.t()} | {:error, String.t()}
  def export_jsonl(db),
    do:
      instrument(:export, %{db: db}, fn ->
        Glider.Turn.call(db, fn -> Native.export_jsonl(db) end)
      end)

  @doc """
  Extensions available in this build and whether this database installed
  them: `[%{name: "context", available: "1.0", installed: "1.0", summary: "..."}]`.
  """
  @spec extensions(db()) :: {:ok, [map()]} | {:error, String.t()}
  def extensions(db) do
    with {:ok, r} <- query(db, "SHOW EXTENSIONS") do
      {:ok,
       Enum.map(r.rows, fn [name, available, installed, summary] ->
         %{name: name, available: available, installed: installed, summary: summary}
       end)}
    end
  end

  @doc """
  Install an extension in this database (`CREATE EXTENSION IF NOT EXISTS`).
  Logged and transactional like any write. See `Glider.Context` for the
  built-in `context` extension.
  """
  @spec create_extension(db(), String.t()) :: :ok | {:error, String.t()}
  def create_extension(db, name) when is_binary(name) do
    with {:ok, n} <- ext_name(name),
         {:ok, _} <- query(db, "CREATE EXTENSION IF NOT EXISTS #{n}"),
         do: :ok
  end

  @doc "Uninstall an extension, deleting what it stored (`DROP EXTENSION IF EXISTS`)."
  @spec drop_extension(db(), String.t()) :: :ok | {:error, String.t()}
  def drop_extension(db, name) when is_binary(name) do
    with {:ok, n} <- ext_name(name),
         {:ok, _} <- query(db, "DROP EXTENSION IF EXISTS #{n}"),
         do: :ok
  end

  defp ext_name(name) do
    if name =~ ~r/^[A-Za-z_][A-Za-z0-9_]*$/,
      do: {:ok, name},
      else: {:error, "not an extension name: #{inspect(name)}"}
  end

  @doc """
  Node, edge, label and index counts, as a map, with the database's
  `"revision"` and `"generation"` (see `revision/2`). A database opened with
  `:hot_size` adds the hot set's counters: `"hot_capacity"`, `"hot_pages"`,
  `"hot_hits"`, `"promotions"`, `"demotions"` and `"prewarmed"` (pages
  loaded at open from the list a previous open left). The page cache's
  traffic is in `Glider.Telemetry.metrics/1`. When the engine has
  recorded a storage read error, `"integrity_error"` holds it, whether or
  not `health/2` saw it first; it is left in place, so the next statement
  still fails with it.

  Two databases holding the same graph report the same counts, but not
  necessarily the same revision, generation or sizes: those describe the
  history and storage of the one database.
  """
  @spec stats(db()) :: {:ok, map()} | {:error, String.t()}
  def stats(db) do
    # A read error the engine recorded is moved onto the handle first (as
    # health/2 does), so it is reported here the same whether or not a
    # probe took it from the engine before; it stays for the next statement.
    with {:ok, kept} <- Glider.Turn.call(db, fn -> Native.read_error(db) end),
         {:ok, r} <- query(db, "STATS") do
      stats = Map.new(r.rows, fn [k, v] -> {k, v} end)
      {:ok, if(kept, do: Map.put_new(stats, "integrity_error", kept), else: stats)}
    end
  end

  @doc """
  The database's revision: a number that grows with every committed
  transaction that changed something, and with nothing else (not a write
  that changes nothing, a checkpoint, a reopen or a restore). It is durable,
  and a replica that has replayed the same transactions reports the same
  one. Keep it beside anything derived from the graph; if it is the same
  later, nothing has changed since. `Glider.Changes` says what did.

      {:ok, rev} = Glider.revision(db)
      {:ok, 1} = Glider.run(db, "CREATE (:Note)")
      {:ok, later} = Glider.revision(db)
      true = later > rev

  The number is a log position, not a count, so it grows by more than one
  a change. With `generation/2` it names one state along one line of
  history: a copy restored from a replica and then written to is a second
  line, so a consumer that keys what it keeps by the pair treats a restore
  as a new source. Cheap: it reads counters the engine keeps, as `stats/1`
  does. Takes `:max_millis` and `:max_steps` like every procedure wrapper.
  """
  @spec revision(db(), keyword()) :: {:ok, non_neg_integer()} | {:error, String.t()}
  def revision(db, opts \\ []) do
    with {:ok, s} <- stats_bounded(db, opts, [], "Glider.revision/2"), do: {:ok, s["revision"]}
  end

  @doc """
  The database's lineage: 32 hex digits naming its line of history, kept
  by replicas and restores (all zeros for a memory graph without a log).
  See `revision/2`.

      {:ok, "00000000000000000000000000000000"} = Glider.generation(db)
  """
  @spec generation(db(), keyword()) :: {:ok, String.t()} | {:error, String.t()}
  def generation(db, opts \\ []) do
    with {:ok, s} <- stats_bounded(db, opts, [], "Glider.generation/2"),
         do: {:ok, s["generation"]}
  end

  @doc """
  One cheap call to run before relying on a graph: its revision and
  lineage, node and edge counts, memory and file sizes, which extensions
  are installed, the change journal's status when it is installed (oldest
  revision it answers for, entries, cap), and whether the engine has
  recorded a storage read error. Returns a `Glider.Health`.

      {:ok, %Glider.Health{revision: rev, read_error: nil, changes: %Glider.Changes.Status{oldest: oldest}}} =
        Glider.health(db)

  It runs no scan of the graph: the counts are the engine's own counters.
  The one thing it reads that grows with the data is the change journal,
  whose status counts its entries (a few milliseconds for a few hundred
  thousand; at most its cap); `changes: false` leaves the journal out.
  `:max_millis` and `:max_steps` are passed to every statement it runs.

  A read error is a page that failed to read (a checksum, a short file).
  The engine records the first one and the next statement fails with it.
  `health` reports it in full and leaves it in place, so that statement
  still fails; run `glider <db> verify`. Inside a transaction it changes
  nothing: none of its statements writes, and none of their failures
  aborts the transaction.

  What it does not tell you: whether the graph is whole. Counters can
  disagree with the records, an edge can point at a node that is gone, and
  derived data can drift from its graph, all without a read error. That
  takes a walk over every record: `Glider.Check.run/2`.
  """
  @spec health(db(), keyword()) :: {:ok, Glider.Health.t()} | {:error, String.t()}
  def health(db, opts \\ []) do
    with {:ok, args, budget} <- Glider.Procedure.split(opts, [:changes], "Glider.health/2"),
         probe = [probe: true] ++ budget,
         {:ok, read_error} <- Glider.Turn.call(db, fn -> Native.read_error(db) end, wait(budget)),
         {:ok, stats} <- stats_bounded(db, budget, [probe: true], "Glider.health/2"),
         {:ok, installed} <- installed_extensions(db, probe),
         {:ok, changes} <-
           changes_status(db, installed, Keyword.get(args, :changes, true), budget),
         {:ok, later} <- Glider.Turn.call(db, fn -> Native.read_error(db) end, wait(budget)) do
      memory =
        stats["memory_bytes"] ||
          (stats["cached_pages"] && stats["page_size"] &&
             stats["cached_pages"] * stats["page_size"])

      {:ok,
       %Glider.Health{
         revision: stats["revision"],
         generation: stats["generation"],
         nodes: stats["nodes"],
         edges: stats["edges"],
         memory_bytes: memory,
         max_memory: stats["max_memory"],
         file_bytes: stats["file_bytes"],
         log_bytes: stats["log_bytes"],
         extensions: installed,
         changes: changes,
         read_error: stats["integrity_error"] || read_error || later,
         waiting: Native.waiting(db)
       }}
    end
  end

  # `opts` are the caller's (only the budget is allowed); `internal` the
  # binding's own (`probe: true`), never taken from a caller.
  defp stats_bounded(db, opts, internal, what) do
    with {:ok, [], budget} <- Glider.Procedure.split(opts, [], what),
         {:ok, r} <- Glider.Procedure.statement(db, "STATS", [], nil, internal ++ budget) do
      {:ok, Map.new(r.rows, fn [k, v] -> {k, v} end)}
    end
  end

  defp installed_extensions(db, opts) do
    with {:ok, r} <- Glider.Procedure.statement(db, "SHOW EXTENSIONS", [], nil, opts) do
      {:ok,
       for(
         [name, _available, version, _summary] <- r.rows,
         version != nil,
         do: %{name: name, version: version}
       )}
    end
  end

  defp changes_status(db, installed, true, budget) do
    if Enum.any?(installed, &(&1.name == "changes")),
      do: Glider.Changes.status(db, budget),
      else: {:ok, nil}
  end

  defp changes_status(_db, _installed, _skip, _budget), do: {:ok, nil}

  @doc """
  Fold the write-ahead log into the database pages and reclaim its space.
  A no-op for in-memory graphs. Refused inside `transaction/2` before
  anything is sent, like every operation that commits on its own: the
  error says so and the transaction carries on.
  """
  @spec checkpoint(db()) :: :ok | {:error, String.t()}
  def checkpoint(db) do
    with :ok <- outside_transaction(db, "Glider.checkpoint/1") do
      instrument(:checkpoint, %{db: db}, fn ->
        unwrap_ok(Glider.Turn.call(db, fn -> Native.checkpoint(db) end))
      end)
    end
  end

  @doc """
  Act on a pending replicator request now. A handle that sits idle between
  writes should call this periodically when the file is replicated; see
  glider's `docs/REPLICATION.md`.
  """
  @spec poll_replication(db()) :: :ok | {:error, String.t()}
  def poll_replication(db),
    do: unwrap_ok(Glider.Turn.call(db, fn -> Native.poll_replication(db) end))

  @doc """
  Release the graph and its file lock now, rather than at garbage collection.

  Safe to call more than once. Any later call on the handle returns
  `{:error, "this graph is closed"}`.

  It waits for a call running now, ahead of the line, and not for another
  process's transaction: that is rolled back, and everyone in the line is
  told the graph is closed.
  """
  @spec close(db()) :: :ok
  def close(db) do
    case Glider.Turn.call(db, fn -> Native.close(db) end) do
      {:ok, :ok} -> :ok
      other -> other
    end
  end

  @doc "The version of the underlying glider engine."
  @spec version() :: String.t()
  def version, do: Native.version()

  # ------------------------------------------------------------------ private

  # A `[:glider, event, ...]` telemetry span whose stop metadata says how it
  # ended: `result: :ok | :error`, and `error:` with the reason.
  defp instrument(event, meta, fun) do
    :telemetry.span([:glider, event], meta, fn ->
      result = fun.()

      case result do
        {:error, reason} -> {result, Map.merge(meta, %{result: :error, error: reason})}
        _ -> {result, Map.put(meta, :result, :ok)}
      end
    end)
  end

  # The NIF returns Result<_, String>, which rustler encodes as {:ok, _} /
  # {:error, reason}. For calls whose success payload is just :ok, collapse the
  # {:ok, :ok} that falls out of that.
  defp unwrap_ok({:ok, :ok}), do: :ok
  defp unwrap_ok({:error, reason}), do: {:error, reason}

  defp stringify(params) do
    Map.new(params, fn
      {k, v} when is_atom(k) ->
        {Atom.to_string(k), v}

      {k, v} when is_binary(k) ->
        {k, v}

      {k, _} ->
        raise ArgumentError, "parameter names must be atoms or strings, got: #{inspect(k)}"
    end)
  end

  defp shape_row(%Query{} = q, row), do: Query.shape(q, row)
  defp shape_row(_q, row), do: row

  defp describe(%Query{} = q), do: q |> Query.to_cypher() |> elem(0)
  defp describe(q), do: q

  @units %{"" => 1, "K" => 1 <<< 10, "M" => 1 <<< 20, "G" => 1 <<< 30, "T" => 1 <<< 40}

  @doc false
  # Sizes for Glider.Replication's options.
  def to_bytes(size), do: bytes(size)

  defp bytes(n) when is_integer(n) and n >= 0, do: n

  defp bytes(s) when is_binary(s) do
    with [_, num, unit] <- Regex.run(~r/^\s*(\d+(?:\.\d+)?)\s*([KMGT]?)(?:i?B)?\s*$/i, s),
         {n, ""} <- Float.parse(num) do
      trunc(n * Map.fetch!(@units, String.upcase(unit)))
    else
      _ -> raise ArgumentError, "not a size: #{inspect(s)} (use bytes, or e.g. \"256M\")"
    end
  end

  defp bytes(other), do: raise(ArgumentError, "not a size: #{inspect(other)}")

  defp to_result(%{columns: columns, rows: rows, graph: graph} = map) do
    %Result{
      columns: columns,
      rows: rows,
      graph: %{nodes: graph.nodes, edges: graph.edges},
      message: Map.get(map, :message),
      touched: Map.get(map, :touched, 0)
    }
  end

  # The schema call is the one place the NIF hands back JSON rather than terms:
  # it is small, and reusing glider's own SCHEMA statement avoids a second
  # definition of what a schema is. OTP 27+ ships :json, so this costs no
  # dependency.
  defp decode_schema(json) do
    decoded = :json.decode(json)

    %{
      labels: entries(decoded, "labels"),
      edge_types: entries(decoded, "edge_types"),
      indexes: entries(decoded, "indexes")
    }
  end

  defp entries(decoded, key) do
    decoded
    |> Map.get(key, [])
    |> Enum.map(fn e -> %{name: Map.get(e, "name"), count: Map.get(e, "count", 0)} end)
  end
end

defmodule Glider.Error do
  @moduledoc "Raised by the bang variants when the engine reports an error."
  defexception [:message, :query]
end
