defmodule Glider.Structure do
  @moduledoc """
  The engine's `structure` extension: which nodes are built alike, which
  shapes repeat, and a compact notation that says each repeated shape once.

  It reports and never merges: two stations of one design are two
  stations, and nothing here adds, deletes, connects or relabels a node.
  The only writes are the ones asked for: `store:` keeps a colouring, a quotient or a
  dictionary in the extension's own keyspace, `write:` sets a colour as a
  node property.

      {:ok, db} = Glider.open()
      :ok = Glider.Structure.install(db)

      for s <- 1..4 do
        Glider.run!(
          db,
          "CREATE (s:Station {code: $c})-[:HAS_SIDE]->(:Side {name: 'Left side of the line'}), " <>
            "(s)-[:HAS_SIDE]->(:Side {name: 'Right side of the line'})",
          c: "ST\#{s}"
        )
      end

      # which nodes are the same shape, to depth 2 along these edges
      {:ok, %Glider.Structure.Slice{rows: rows, fresh: :fresh}} =
        Glider.Structure.colors(db, depth: 2, types: ["HAS_SIDE"], labels: ["Station"])

      # keep a dictionary of the repeated shapes once...
      {:ok, %Glider.Structure.Plan{}} = Glider.Structure.plan(db, types: ["HAS_SIDE"], store: "plant")

      # ...then describe any selection of nodes with it, shortly and exactly
      ids = Glider.all(db, "MATCH (s:Station {code: 'ST1'})-[*0..1]->(x) RETURN id(x)") |> List.flatten()
      {:ok, %Glider.Structure.Compact{text: text, kept: kept, fresh: :fresh}} =
        Glider.Structure.compact(db, ids, "plant")

      {:ok, %{text: dictionary}} = Glider.Structure.dictionary_text(db, "plant")

  ## What there is

    * Colours (`colors/2`): Weisfeiler-Lehman colours, equal exactly when
      the surroundings to a depth cannot be told apart by labels, chosen
      properties and typed, directed edges. Kept colourings: `store:`,
      `read/3`, `stored/2`, `drop/3`.
    * Classes (`classes/2`): interchangeable nodes, by neighbours (exact)
      or by colour.
    * Templates (`templates/2`, `expand/3`): shapes that repeat along a
      hierarchy, their instances, and each instance rebuilt from the
      definition.
    * Quotients (`quotient/2`, `quotients/2`, `drop_quotient/3`) group nodes
      and edges and give each class or edge row an expansion handle.
    * Path patterns and chains (`paths/2`).
    * The plan (`plan/2`): which templates and chain patterns make a text
      shorter, measured by writing it both ways. Kept dictionaries:
      `store:`, `dictionaries/2`, `drop_dictionary/3`.
    * The compact notation `glider-compact/1` (`compact/4`,
      `dictionary_text/3`).

  Glider's `docs/EXTENSIONS.md`, "structure" and "Templates", says what
  each argument means; option names here are the engine's, as atoms, and
  values are passed as `$` parameters (atoms such as `:out`, `:stable`,
  `:require` as their names).

  ## Results

  Rows are maps keyed by the engine's column names (binaries from data,
  never atoms). Kept colourings and dictionaries are
  `Glider.Structure.Colouring` and `Glider.Structure.Dictionary`.

  Everything a caller acts on comes from the one statement that returned
  the rows, through its end row: which keeping of a kept record was read
  (`kept`), the revision it reflects (`revision`) and whether it is fresh
  (`fresh`: `:fresh`, `:stale` or `:unknown`). No call here runs a second
  statement or opens a transaction of its own, so concurrent readers of
  one handle wait only for each other's statements.

  ## Slices and streams

  `colors/2`, `classes/2`, `read/3`, `templates/2`, `expand/3`, `paths/2`,
  `quotient/2` and `plan/2` answer a slice at a time (at most 9,999 rows and the
  engine's end row a call; `limit:` lowers it). Pass `after` back exactly
  as given with the same other options for the next slice, or use
  `stream/3`.

  What an answer in slices is true of depends on what it reads:

  | call | reads | between two slices, by default |
  |---|---|---|
  | `read/3` | a kept colouring's rows only | one keeping is one state: kept again or dropped is `Replaced`; a graph write only makes it say `fresh: :stale` |
  | `quotient/2` with `name:` | one kept quotient | as `read/3` |
  | `expand/3` with a kept quotient handle | the kept definition and current graph members | as a kept dictionary and its live instances |
  | `classes/2` with `by: :colors, colors:` | a kept colouring's rows only | as `read/3` |
  | `read/3`, `classes(by: :colors, colors:)` with `identity:` | a kept colouring, and identity values from the graph now | `Replaced`; `Glider.Moved` if the record turns stale during the answer; `Glider.Structure.StaleRecord` if it was not fresh when the answer began |
  | `templates/2`, `expand/3`, `plan/2` with `dictionary:` | a kept dictionary, and which nodes are instances from the graph now | as the row above |
  | `colors/2`, `classes/2`, `templates/2`, `paths/2`, `plan/2`, `expand/3` otherwise | the graph now | `Glider.Moved` once the database moved |
  | `compact/4`, `dictionary_text/3` | a kept dictionary (and, for `compact/4`, the selection now) | one statement: one state |
  | `Glider.Check.run/2` | the graph now | `Glider.Moved` once the database moved |

  The engine's freshness of the record decides these: a fresh record
  means no node or edge has changed since it was kept (with the `changes`
  journal; without it, nothing but this extension's own records), so the
  graph is as it was at the first slice. Once a record is stale, its
  answers cannot show whether the graph changed between two slices, so
  such an answer is not continued past its first slice: the stream call
  returns `{:error, %Glider.Structure.StaleRecord{}}` before any row when
  the answer does not fit in one slice (keep the record again, ask in one
  call with a larger `limit:`, or accept `mixed:`/`partial:`).

  Options that would do nothing in a combination are refused before
  anything is sent: `colors:` without `by: :colors`, `fresh:` without a kept
  record, the hierarchy options (`types:`, `dir:`, `labels:`, `min_nodes:`,
  `min_count:`, `max_nodes:`, `identity:`) with `dictionary:` (the kept
  dictionary's own apply), and the like. What counts as moved, and the
  ways to an answer on a busy database, are in `Glider.Moved`. A caller
  that accepts a mix of states passes `mixed: true` to a call continued
  with `after:`. An answer the engine can still continue says `fresh: :stale`.

  `stream/3` returns the answer's facts (`kept`, `revision`, `fresh`) with
  an enumerable that gives the rows of one whole answer or raises; its
  `partial: true` gives the slices and the cut-off as data instead.

  ## Freshness

  `fresh: :require` refuses a stale kept record as data:
  `{:error, %Glider.Structure.Stale{}}` with the keeping, its revision and
  its freshness, from the same statement. A colouring kept by an older
  build that cannot be read in slices is
  `{:error, %Glider.Structure.KeepAgain{}}`: keep it again.

  Of the reasons the engine has for not answering, a caller of these
  functions can receive `stale`, `replaced`, `keep_again` and `moved`. A
  continuation whose order the engine can no longer locate returns
  `Glider.Moved` even when `mixed: true`. Freshness is
  `:fresh` or `:stale` here (`:unknown` comes only from vector spaces,
  which this library does not wrap yet).

  ## Budgets, transactions, telemetry

  Every function takes `:max_millis` and `:max_steps`, the statement
  budget, and the engine keeps it in every procedure: a stopped call is
  `{:error, "statement stopped: ..."}` (the binding's error for a stopped
  statement, never an answer and never a `Stale` or `Replaced`), and a
  stream stopped that way raises `Glider.Error`; carry on with
  `partial: true` and `after:` set to the last slice's `after`. Unknown options are errors that name them.

  A call that writes nothing (no `store:` or `write:`) leaves a caller's
  transaction as it was, whatever it answers. A call that keeps something
  and is stopped after writing inside a transaction spends it: the engine
  rolls everything in it back and `Glider.transaction/2` returns an error
  saying nothing was committed. Every statement is a
  `[:glider, :query, ...]` telemetry span with `:procedure` naming the
  engine procedure (`"structure.colors"`, ...).
  """

  alias Glider.Procedure

  alias Glider.Structure.{
    Colouring,
    Compact,
    Dictionary,
    KeepAgain,
    Plan,
    Replaced,
    Slice,
    Stale,
    StaleRecord
  }

  @max_rows 10_000

  @colors [
    :depth,
    :max_depth,
    :types,
    :dir,
    :props,
    :labels,
    :identity,
    :store,
    :write,
    :summary,
    :after,
    :limit,
    :mixed
  ]
  @classes [
    :by,
    :labels,
    :keys,
    :types,
    :dir,
    :colors,
    :identity,
    :min_size,
    :members,
    :summary,
    :fresh,
    :depth,
    :props,
    :after,
    :limit,
    :mixed
  ]
  @read [:identity, :fresh, :after, :limit]
  @templates [
    :types,
    :dir,
    :labels,
    :min_nodes,
    :min_count,
    :max_nodes,
    :identity,
    :instances,
    :grouped,
    :dictionary,
    :fresh,
    :after,
    :limit,
    :mixed
  ]
  @partition ~w(by key colors depth max_depth props label labels types dir)a
  @quotient @partition ++ [:store, :name, :text, :fresh, :after, :limit, :mixed]
  @expand [
    :root,
    :dictionary,
    :fresh,
    :types,
    :dir,
    :labels,
    :min_nodes,
    :min_count,
    :max_nodes,
    :identity,
    :after,
    :limit,
    :mixed
  ]
  # expand's rows carry labels and properties: a slice of the engine's 9,999
  # can pass the result's byte cap, so a call takes fewer unless asked.
  @expand_rows 2_000

  @paths [:kind, :types, :dir, :labels, :min_count, :max_hops, :after, :limit, :mixed]
  @plan [
    :types,
    :dir,
    :labels,
    :nodes,
    :min_nodes,
    :min_count,
    :max_nodes,
    :identity,
    :by,
    :quotient,
    :lambda,
    :store,
    :dictionary,
    :fresh,
    :text,
    :find,
    :after,
    :limit,
    :mixed
  ]
  @compact [:fresh, :by, :find]

  @typedoc "What a question about a kept record that the engine does not answer comes back as."
  @type cannot :: Stale.t() | Replaced.t() | KeepAgain.t()

  @doc """
  Install the extension in this database (a no-op if it already is).
  Takes `:max_millis` and `:max_steps`.

      {:ok, db} = Glider.open()
      :ok = Glider.Structure.install(db)
  """
  @spec install(Glider.db(), keyword()) :: :ok | {:error, String.t()}
  def install(db, opts \\ []) do
    with {:ok, [], budget} <- Procedure.split(opts, [], "Glider.Structure.install/2") do
      Procedure.span(db, "structure.install", fn ->
        case Procedure.statement(
               db,
               "CREATE EXTENSION IF NOT EXISTS structure",
               [],
               nil,
               budget
             ) do
          {:ok, _} -> :ok
          {:error, _} = error -> error
        end
      end)
    end
  end

  # ------------------------------------------------------------ colours

  @doc """
  Colour every node (of `:labels`, when given), one slice of the answer.

  Options: `:depth` (a number, default 3, or `:stable`), `:max_depth`,
  `:types`, `:dir` (`:out`, `:in`, `:both`), `:props`, `:labels`,
  `:identity`, `:store` (keep it under a name), `:write` (set the colour as
  this property), `:summary` (one row per depth instead), `:after`,
  `:limit`, `:mixed`, and the budget.

  Rows are `%{"id" => id, "color" => hex}` (and `"identity"`), in id order;
  with `summary: true`, `%{"depth" => d, "colors" => n, "selected" => m}`.

      {:ok, db} = Glider.open()
      :ok = Glider.Structure.install(db)
      Glider.run!(db, "CREATE (:A)-[:R]->(:B), (:A)-[:R]->(:B)")
      {:ok, %Glider.Structure.Slice{rows: [%{"color" => c}, %{"color" => c}], complete: true}} =
        Glider.Structure.colors(db, depth: 1, labels: ["A"])
  """
  @spec colors(Glider.db(), keyword()) :: {:ok, Slice.t()} | {:error, String.t()}
  def colors(db, opts \\ []) do
    with {:ok, args, budget} <- Procedure.split(opts, @colors, "Glider.Structure.colors/2"),
         :ok <- limit(args) do
      slice(db, "structure.colors", args, budget, :graph)
    end
  end

  @doc """
  Interchangeable nodes, largest class first, one slice of the answer.

  Options: `:by` (`:neighbours`, the default, or `:colors`), `:labels`,
  `:keys`, `:types`, `:dir`, `:colors` (a kept colouring's name, with
  `by: :colors`), `:fresh` (`:report` or `:require`, for a kept colouring),
  `:depth`, `:props` (for colours computed in the call), `:identity`,
  `:min_size`, `:members`, `:summary`, `:after`, `:limit`, `:mixed`, and the budget.

  Rows are `%{"class" => n, "size" => s, "first" => id, "members" => [id]}`
  (and `"identities"`). The members are distinct nodes that the structure
  cannot tell apart, never one thing.

      {:ok, db} = Glider.open()
      :ok = Glider.Structure.install(db)
      Glider.run!(db, "CREATE (:A)-[:R]->(:B), (:A)-[:R]->(:B)")
      {:ok, _} = Glider.Structure.colors(db, depth: 1, labels: ["A"], store: "designs")
      {:ok, %Glider.Structure.Slice{rows: [%{"size" => 2}], fresh: :fresh}} =
        Glider.Structure.classes(db, by: :colors, colors: "designs")
  """
  @spec classes(Glider.db(), keyword()) :: {:ok, Slice.t()} | {:error, cannot() | String.t()}
  def classes(db, opts \\ []) do
    with {:ok, args, budget} <- Procedure.split(opts, @classes, "Glider.Structure.classes/2"),
         :ok <- limit(args),
         :ok <- effective(:classes, args) do
      slice(db, "structure.classes", args, budget, reads(args, :colors))
    end
  end

  @doc """
  Read a kept colouring back, one slice of it. The slice's `kept`,
  `revision` and `fresh` say which keeping was read, the revision it was
  computed at, and whether the database has moved since in a way that
  matters to it, from the same statement as the rows.

  Options: `:identity`, `:fresh` (`:report`, the default, or `:require`),
  `:after`, `:limit`, and the budget.

      {:ok, db} = Glider.open()
      :ok = Glider.Structure.install(db)
      Glider.run!(db, "CREATE (:A)-[:R]->(:B)")
      {:ok, _} = Glider.Structure.colors(db, depth: 1, store: "designs")
      {:ok, %Glider.Structure.Slice{rows: [_, _], fresh: :fresh, kept: kept}} =
        Glider.Structure.read(db, "designs")
  """
  @spec read(Glider.db(), String.t(), keyword()) ::
          {:ok, Slice.t()} | {:error, cannot() | String.t()}
  def read(db, name, opts \\ []) when is_binary(name) do
    with {:ok, args, budget} <- Procedure.split(opts, @read, "Glider.Structure.read/3"),
         :ok <- limit(args) do
      slice(db, "structure.read", [name: name] ++ args, budget, reads(args, :always))
    end
  end

  @doc """
  The kept colourings, as `Glider.Structure.Colouring`s. Each has its
  `kept` identity, the one a read of it names in its slices.

      {:ok, db} = Glider.open()
      :ok = Glider.Structure.install(db)
      {:ok, _} = Glider.Structure.colors(db, store: "designs")
      {:ok, [%Glider.Structure.Colouring{name: "designs", fresh: true}]} =
        Glider.Structure.stored(db)
  """
  @spec stored(Glider.db(), keyword()) :: {:ok, [Colouring.t()]} | {:error, String.t()}
  def stored(db, opts \\ []) do
    with {:ok, [], budget} <- Procedure.split(opts, [], "Glider.Structure.stored/2"),
         {:ok, r} <- Procedure.call(db, "structure.stored", [], [probe: true] ++ budget) do
      {:ok, r.columns |> Procedure.maps(r.rows) |> Enum.map(&colouring/1)}
    end
  end

  @doc """
  Forget a kept colouring. An answer read from it before then cannot be
  continued (`Glider.Structure.Replaced`).

      {:ok, db} = Glider.open()
      :ok = Glider.Structure.install(db)
      {:ok, _} = Glider.Structure.colors(db, store: "designs")
      :ok = Glider.Structure.drop(db, "designs")
  """
  @spec drop(Glider.db(), String.t(), keyword()) :: :ok | {:error, String.t()}
  def drop(db, name, opts \\ []) when is_binary(name) do
    with {:ok, [], budget} <- Procedure.split(opts, [], "Glider.Structure.drop/3"),
         {:ok, _} <- Procedure.call(db, "structure.drop", [name: name], budget),
         do: :ok
  end

  @doc """
  Compute a quotient by labels, property or colours. With `store:` the single
  summary row identifies the keeping. With `name:` read its class and edge
  rows (or `text: true` lines) and their freshness in one statement.
  Pass the slice's opaque `after` with the same options to continue.

      {:ok, db} = Glider.open()
      :ok = Glider.Structure.install(db)
      {:ok, %{rows: [], complete: true}} = Glider.Structure.quotient(db)
  """
  @spec quotient(Glider.db(), keyword()) :: {:ok, Slice.t()} | {:error, term()}
  def quotient(db, opts \\ []) do
    with {:ok, args, budget} <- Procedure.split(opts, @quotient, "Glider.Structure.quotient/2"),
         :ok <- limit(args),
         :ok <- effective(:quotient, args) do
      slice(db, "structure.quotient", args, budget, reads_of(:quotient, args))
    end
  end

  @doc """
  List kept quotient definitions, sizes and freshness as column-keyed maps.

      {:ok, db} = Glider.open()
      :ok = Glider.Structure.install(db)
      {:ok, []} = Glider.Structure.quotients(db)
  """
  def quotients(db, opts \\ []) do
    with {:ok, [], budget} <- Procedure.split(opts, [], "Glider.Structure.quotients/2"),
         {:ok, r} <- Procedure.call(db, "structure.quotients", [], [probe: true] ++ budget),
         do: {:ok, Procedure.maps(r.columns, r.rows)}
  end

  @doc """
  Forget a kept quotient and invalidate its handles.

      {:ok, db} = Glider.open()
      :ok = Glider.Structure.install(db)
      {:ok, _} = Glider.Structure.quotient(db, store: "plant")
      :ok = Glider.Structure.drop_quotient(db, "plant")
  """
  def drop_quotient(db, name, opts \\ []) when is_binary(name) do
    with {:ok, [], budget} <- Procedure.split(opts, [], "Glider.Structure.drop_quotient/3"),
         {:ok, _} <- Procedure.call(db, "structure.drop", [quotient: name], budget),
         do: :ok
  end

  # ------------------------------------------------------------ templates

  @doc """
  Shapes that repeat along a hierarchy, largest estimated saving first,
  one slice of the answer.

  Options: `:types`, `:dir` (`:out` or `:in`), `:labels`, `:min_nodes`,
  `:min_count`, `:max_nodes`, `:identity`, `:instances` (a template id, or
  `"*"`, to list instances instead), `:grouped`, `:dictionary` (a kept
  dictionary's templates instead), `:fresh`, `:after`, `:limit`, `:mixed`, and the
  budget.

  Rows are `%{"rank", "template", "root", "nodes", "edges", "slots",
  "instances", "plain_tokens", "saving_bytes", "saving_tokens",
  "definition"}`; with `:instances`, `%{"template", "root", "handle",
  "slots"}`.

      {:ok, db} = Glider.open()
      :ok = Glider.Structure.install(db)
      Glider.run!(db, "CREATE (:S)-[:HAS]->(:T {n: 'x'}), (:S)-[:HAS]->(:T {n: 'x'})")
      {:ok, %Glider.Structure.Slice{rows: [%{"template" => _, "instances" => 2}]}} =
        Glider.Structure.templates(db, types: ["HAS"])
  """
  @spec templates(Glider.db(), keyword()) :: {:ok, Slice.t()} | {:error, cannot() | String.t()}
  def templates(db, opts \\ []) do
    with {:ok, args, budget} <-
           Procedure.split(opts, @templates, "Glider.Structure.templates/2"),
         :ok <- limit(args),
         :ok <- effective(:templates, args) do
      slice(db, "structure.templates", args, budget, reads(args, :dictionary))
    end
  end

  @doc """
  Exactly the nodes, edges and values of a template's instances (`of:` a
  template id, `root:` an id or a list of at most 1,000), or of a chain's
  interior (`of: "chain:<id>"`), rebuilt from the definition after checking
  each root in full; one slice of the answer.

  For a quotient row, pass its `handle`. For a computed quotient, repeat its
  partition arguments. A kept quotient handle identifies its own keeping and
  accepts `fresh: :require` when the caller needs current membership.

  A slice holds whole instances (unless one alone is larger than the
  slice), and every row names its root. A call returns at most `limit:`
  rows (2,000 by default, since these rows carry every label and value; at
  most 9,999). An answer larger than that is not refused: the slice says
  `complete: false`; pass its `after` back for the next, or take it all
  with `stream(db, {:expand, of}, opts)`. If a call fails with the result's
  byte cap (instances with large values), ask with a smaller `limit:`.

  Options: `:root`, `:dictionary` (use a kept dictionary's templates),
  `:fresh`, the arguments `templates/2` was asked with (`:types`, `:dir`,
  `:labels`, `:min_nodes`, `:min_count`, `:max_nodes`, `:identity`),
  `:after`, `:limit`, `:mixed`, and the budget.

  Rows are maps: `"kind"` (`"node"` or `"edge"`), `"id"`, `"labels"`,
  `"type"`, `"from"`, `"to"`, `"props"` (a map with binary keys) and
  `"root"`.

      {:ok, db} = Glider.open()
      :ok = Glider.Structure.install(db)
      Glider.run!(db, "CREATE (:S)-[:HAS]->(:T {n: 'x'}), (:S)-[:HAS]->(:T {n: 'x'})")
      {:ok, %{rows: [%{"template" => t} | _]}} = Glider.Structure.templates(db, types: ["HAS"])
      [[root]] = Glider.all(db, "MATCH (s:S) RETURN id(s) ORDER BY id(s) LIMIT 1")
      {:ok, %Glider.Structure.Slice{rows: [_, _, _], complete: true}} =
        Glider.Structure.expand(db, t, root: root, types: ["HAS"])
  """
  @spec expand(Glider.db(), String.t(), keyword()) ::
          {:ok, Slice.t()} | {:error, cannot() | String.t()}
  def expand(db, of, opts \\ []) when is_binary(of) do
    with {:ok, args, budget} <-
           Procedure.split(opts, expand_options(of), "Glider.Structure.expand/3"),
         :ok <- limit(args),
         :ok <- effective({:expand, of}, args),
         args = Keyword.put_new(args, :limit, @expand_rows),
         {:ok, s} <-
           slice(db, "structure.expand", [of: of] ++ args, budget, reads_of({:expand, of}, args)) do
      {:ok, %{s | rows: Enum.map(s.rows, &props_map/1)}}
    end
  end

  @doc """
  Label and edge-type sequences that many paths follow (`kind: :patterns`,
  the default), or runs of nodes with one way in and one way out
  (`kind: :chains`), one slice of the answer.

  Options: `:kind`, `:types`, `:dir`, `:labels`, `:min_count`, `:max_hops`,
  `:after`, `:limit`, `:mixed`, and the budget. Pattern rows are `%{"rank",
  "pattern", "path", "hops", "paths", "ends", "maximal"}`; chain rows
  `%{"chain", "pattern", "path", "hops", "from", "to", "interior", "nodes"}`.

      {:ok, db} = Glider.open()
      :ok = Glider.Structure.install(db)
      Glider.run!(db, "CREATE (:S)-[:HAS]->(:T), (:S)-[:HAS]->(:T)")
      {:ok, %Glider.Structure.Slice{rows: [%{"path" => "(:S) -HAS-> (:T)"}]}} =
        Glider.Structure.paths(db, types: ["HAS"])
  """
  @spec paths(Glider.db(), keyword()) :: {:ok, Slice.t()} | {:error, String.t()}
  def paths(db, opts \\ []) do
    with {:ok, args, budget} <- Procedure.split(opts, @paths, "Glider.Structure.paths/2"),
         :ok <- limit(args) do
      slice(db, "structure.paths", args, budget, :graph)
    end
  end

  # ------------------------------------------------------------ the plan

  @doc """
  Which templates and chain patterns make the text of the graph (or of
  `nodes:`) shorter, measured by writing it both ways; one slice of the
  candidates.

  Options: `:types`, `:dir`, `:labels`, `:nodes`, `:min_nodes`,
  `:min_count`, `:max_nodes`, `:identity`, `:by` (`:tokens` or `:bytes`),
  `:lambda`, `:store` (keep the chosen dictionary under a name),
  `:dictionary` (write with a kept one), `:fresh`, `:text` (`:compact`,
  `:plain` or `:dictionary`), `:find`, `:after`, `:limit`, `:mixed`, and the budget.

  Pass `quotient:` with a kept name to weigh its lossy summary against the
  whole graph. Use `text: :quotient` to include the candidate text.

  Returns a `Glider.Structure.Plan`; given `dictionary:`, its `kept`,
  `revision` and `fresh` say which keeping was used and how it stands.
  Without a kept dictionary and `nodes:`, this reads the whole graph.

      {:ok, db} = Glider.open()
      :ok = Glider.Structure.install(db)
      Glider.run!(db, "CREATE (:S)-[:HAS]->(:T {n: 'a long constant text'}), (:S)-[:HAS]->(:T {n: 'a long constant text'})")
      {:ok, %Glider.Structure.Plan{total: %{"id" => _hash}, complete: true}} =
        Glider.Structure.plan(db, types: ["HAS"], store: "plant")
  """
  @spec plan(Glider.db(), keyword()) :: {:ok, Plan.t()} | {:error, cannot() | String.t()}
  def plan(db, opts \\ []) do
    with {:ok, args, budget} <- Procedure.split(opts, @plan, "Glider.Structure.plan/2"),
         :ok <- limit(args),
         :ok <- effective(:plan, args),
         :ok <- ids(Keyword.get(args, :nodes)),
         {:ok, a} <- sliced(db, "structure.plan", args, budget, reads(args, :dictionary)) do
      rows = Procedure.maps(a.columns, a.rows)
      {total, candidates} = Enum.split_with(rows, &(&1["kind"] == "total"))

      {:ok,
       %Plan{
         total: List.first(total),
         candidates: candidates,
         complete: a.end.complete,
         after: a.end.next,
         kept: a.end.kept,
         revision: a.end.revision,
         fresh: a.end.fresh,
         message: a.message
       }}
    end
  end

  @doc """
  The kept dictionaries, as `Glider.Structure.Dictionary`s.

      {:ok, db} = Glider.open()
      :ok = Glider.Structure.install(db)
      {:ok, _} = Glider.Structure.plan(db, store: "plant")
      {:ok, [%Glider.Structure.Dictionary{name: "plant", fresh: true}]} =
        Glider.Structure.dictionaries(db)
  """
  @spec dictionaries(Glider.db(), keyword()) :: {:ok, [Dictionary.t()]} | {:error, String.t()}
  def dictionaries(db, opts \\ []) do
    with {:ok, [], budget} <- Procedure.split(opts, [], "Glider.Structure.dictionaries/2"),
         {:ok, r} <- Procedure.call(db, "structure.dictionaries", [], [probe: true] ++ budget) do
      {:ok, r.columns |> Procedure.maps(r.rows) |> Enum.map(&dictionary/1)}
    end
  end

  @doc """
  Forget a kept dictionary.

      {:ok, db} = Glider.open()
      :ok = Glider.Structure.install(db)
      {:ok, _} = Glider.Structure.plan(db, store: "plant")
      :ok = Glider.Structure.drop_dictionary(db, "plant")
  """
  @spec drop_dictionary(Glider.db(), String.t(), keyword()) :: :ok | {:error, String.t()}
  def drop_dictionary(db, name, opts \\ []) when is_binary(name) do
    with {:ok, [], budget} <- Procedure.split(opts, [], "Glider.Structure.drop_dictionary/3"),
         {:ok, _} <- Procedure.call(db, "structure.drop", [dictionary: name], budget),
         do: :ok
  end

  # ------------------------------------------------------------ the notation

  @doc """
  Write a selection of nodes (ids) in `glider-compact/1` with the kept
  dictionary `dictionary`, for a reader (a language model) that has the
  dictionary's text (`dictionary_text/3`) once.

  Returns a `Glider.Structure.Compact`, everything from the one statement
  that wrote the text: the text, the hash of the dictionary it was written
  with (the text's first line names it when a template or pattern is
  used), which keeping of the dictionary was used (`kept`), the revision
  it was made at, whether it is fresh (`:fresh`, `:stale`), and the sizes
  of the text and of the same nodes written plainly.

  Options: `:fresh` (`:report`, the default, or `:require`, which refuses a
  stale dictionary as data: `{:error, %Glider.Structure.Stale{}}`), `:by`
  (`:tokens` or `:bytes`), `:find` (`:graph` finds the selection's
  instances over the whole graph instead, the same text, for checking), and
  the budget. It reads only the selection, the owners above it and the
  definitions it can use, and writes nothing.

  A stale dictionary costs uses, never truth: a node is written as part of
  a use only where it agrees with the graph now in everything the
  definition says; anything else is written plainly.

      {:ok, db} = Glider.open()
      :ok = Glider.Structure.install(db)
      Glider.run!(db, "CREATE (:S)-[:HAS]->(:T {n: 'a long constant text'}), (:S)-[:HAS]->(:T {n: 'a long constant text'})")
      {:ok, _} = Glider.Structure.plan(db, types: ["HAS"], store: "plant")
      {:ok, %Glider.Structure.Compact{text: "# glider-compact/1" <> _, fresh: :fresh}} =
        Glider.Structure.compact(db, [1, 2], "plant")
  """
  @spec compact(Glider.db(), [non_neg_integer()], String.t(), keyword()) ::
          {:ok, Compact.t()} | {:error, cannot() | String.t()}
  def compact(db, nodes, dictionary, opts \\ []) when is_list(nodes) and is_binary(dictionary) do
    with {:ok, args, budget} <- Procedure.split(opts, @compact, "Glider.Structure.compact/4"),
         :ok <- ids(nodes),
         args = [dictionary: dictionary, nodes: nodes, text: "compact", limit: 1] ++ args,
         {:ok, total, e} <- total(db, args, budget) do
      {:ok,
       %Compact{
         text: total["text"],
         hash: total["id"],
         dictionary: dictionary,
         kept: e.kept,
         revision: e.revision,
         fresh: e.fresh,
         bytes: total["use_bytes"],
         tokens: total["use_tokens"],
         plain_bytes: total["plain_bytes"],
         plain_tokens: total["plain_tokens"],
         saving_bytes: total["saving_bytes"],
         saving_tokens: total["saving_tokens"]
       }}
    end
  end

  @doc """
  A kept dictionary's own text in `glider-compact/1` (its legend,
  definitions and patterns), to give a reader once beside the texts
  `compact/4` writes with it, with which keeping it is, its revision and
  whether it is fresh. Reads the kept dictionary only.

  Options: `:fresh` and the budget.

      {:ok, db} = Glider.open()
      :ok = Glider.Structure.install(db)
      {:ok, _} = Glider.Structure.plan(db, store: "plant")
      {:ok, %{text: "# .k: a template's k-th node" <> _, fresh: :fresh}} =
        Glider.Structure.dictionary_text(db, "plant")
  """
  @spec dictionary_text(Glider.db(), String.t(), keyword()) ::
          {:ok,
           %{
             text: String.t(),
             kept: String.t(),
             revision: non_neg_integer(),
             fresh: :fresh | :stale | :unknown
           }}
          | {:error, cannot() | String.t()}
  def dictionary_text(db, dictionary, opts \\ []) when is_binary(dictionary) do
    with {:ok, args, budget} <-
           Procedure.split(opts, [:fresh], "Glider.Structure.dictionary_text/3"),
         args = [dictionary: dictionary, nodes: [], text: "dictionary", limit: 1] ++ args,
         {:ok, total, e} <- total(db, args, budget) do
      {:ok, %{text: total["text"], kept: e.kept, revision: e.revision, fresh: e.fresh}}
    end
  end

  # ------------------------------------------------------------ streams

  @doc """
  One whole answer in slices. The call fetches the first slice and
  returns `{:ok, %Glider.Answer{}}`: the answer's facts (`kept`, the
  keeping of a kept record it reads; `revision`; `fresh`, how that record
  or the graph stood at the first slice) and an enumerable of its rows
  (maps), read lazily from then on, following the end row's cursor as
  given and ending after the slice that says it is complete. The handle is
  free between slices. A first slice that cannot be had is the call's
  `{:error, reason}`: `Stale` (under `fresh: :require`), `KeepAgain`, or a
  string. So a stale kept record is never consumed without the caller
  having been handed `fresh: :stale`.

  `procedure` is `:colors`, `:classes`, `:templates`, `:paths`, `:quotient`,
  `{:read, name}` for a kept colouring, or `{:expand, of}`; `opts` are that
  function's (`store:`, `write:` and `mixed:` are refused). `:after` starts
  from a cursor a slice gave.

  Consumed in any way (`Enum.to_list/1`, a comprehension, `Enum.reduce/3`,
  `Stream.take_while/2`), the answer gives the rows of one whole answer
  about what its facts describe, or raises (see the table in the
  moduledoc for which call reads what):

    * `Glider.Structure.Replaced` - the kept record was kept again or
      dropped between two slices;
    * `Glider.Structure.Stale` - asked with `fresh: :require`, and the kept
      record is not fresh at a later slice;
    * `Glider.Moved` - the answer reads the graph now, and the database
      moved after its first slice (see `Glider.Moved` for what to do);
    * `Glider.Error` - any other failure (a budget stop).

  The structs are exceptions carrying the engine's facts, so whoever
  rescues one has the reason as data.

  With `partial: true` the answer yields the `Glider.Structure.Slice`s
  themselves (each with `after`, `kept`, `revision`, `fresh`), goes on
  across a moved database (its slices say `fresh: :stale`), and ends with
  `Replaced`, `Stale`, `KeepAgain` or `Glider.Moved` as its last element instead of
  raising: an answer that may be partial or about a mix of states, for a
  caller that handles that itself. A failure still raises, and such an
  answer can be carried on with `after:` set to the last slice's `after`.

      {:ok, db} = Glider.open()
      :ok = Glider.Structure.install(db)
      Glider.run!(db, "CREATE (:A), (:A), (:B)")
      {:ok, _} = Glider.Structure.colors(db, store: "designs")
      {:ok, %Glider.Answer{kept: kept, fresh: :fresh} = answer} =
        Glider.Structure.stream(db, {:read, "designs"}, limit: 2)

      [%{"id" => _, "color" => _}, _, _] = Enum.to_list(answer)

      {:ok, slices} = Glider.Structure.stream(db, {:read, "designs"}, limit: 2, partial: true)
      [%Glider.Structure.Slice{complete: false, kept: ^kept}, %Glider.Structure.Slice{complete: true}] =
        Enum.to_list(slices)
  """
  @spec stream(Glider.db(), atom() | {:read | :expand, String.t()}, keyword()) ::
          {:ok, Glider.Answer.t()} | {:error, cannot() | Glider.Moved.t() | String.t()}
  def stream(db, procedure, opts \\ []) do
    {partial, opts} = Keyword.pop(opts, :partial, false)

    with {:ok, allowed, fetch, what} <- streamable(db, procedure),
         {:ok, args, _} <- Procedure.split(opts, allowed, "Glider.Structure.#{what}"),
         :ok <- streamed(args),
         :ok <- effective_for_stream(procedure, args) do
      {start, opts} = Keyword.pop(opts, :after)
      opts = if partial == true and allowed != @read, do: [mixed: true] ++ opts, else: opts

      both? = reads_of(procedure, args) == :both and partial != true

      Procedure.answer(
        "structure",
        start,
        fn cursor, first ->
          case fetch.(Keyword.put(opts, :after, cursor)) do
            # a stale record read with the graph: one state cannot be shown
            # past this slice, so the call refuses before any row
            {:ok, %Slice{complete: false, kept: k, fresh: f} = s}
            when first == nil and both? and f != :fresh ->
              {:error, %StaleRecord{procedure: "structure", kept: k, revision: s.revision}}

            {:ok, %Slice{} = s} ->
              {:ok, s, %{complete: s.complete, next: s.after}}

            # it began fresh and is stale now: the database moved during it
            {:error, %StaleRecord{} = e} when first != nil and first.fresh == :fresh ->
              {:error, %Glider.Moved{procedure: e.procedure, revision: e.revision}}

            other ->
              other
          end
        end,
        fn s -> %{kept: s.kept, revision: s.revision, fresh: s.fresh} end,
        & &1.rows,
        &same/2,
        partial == true
      )
    end
  end

  defp effective_for_stream({:read, _}, _args), do: :ok
  defp effective_for_stream(:colors, _args), do: :ok
  defp effective_for_stream(:paths, _args), do: :ok
  defp effective_for_stream(procedure, args), do: effective(procedure, args)

  defp reads_of({:read, _}, args), do: reads(args, :always)
  defp reads_of(:classes, args), do: reads(args, :colors)
  defp reads_of(:templates, args), do: reads(args, :dictionary)
  defp reads_of(:quotient, args), do: if(args[:name], do: :kept, else: :graph)
  defp reads_of({:expand, "q." <> _}, _args), do: :both
  defp reads_of({:expand, _}, args), do: reads(args, :dictionary)
  defp reads_of(_, _args), do: :graph

  defp streamable(db, procedure) do
    case procedure do
      :colors ->
        {:ok, @colors, &colors(db, &1), "colors/2"}

      :quotient ->
        {:ok, @quotient, &quotient(db, &1), "quotient/2"}

      :classes ->
        {:ok, @classes, &classes(db, &1), "classes/2"}

      :templates ->
        {:ok, @templates, &templates(db, &1), "templates/2"}

      :paths ->
        {:ok, @paths, &paths(db, &1), "paths/2"}

      {:read, name} when is_binary(name) ->
        {:ok, @read, &read(db, name, &1), "read/3"}

      {:expand, of} when is_binary(of) ->
        {:ok, expand_options(of), &expand(db, of, &1), "expand/3"}

      other ->
        {:error, "Glider.Structure.stream/3 cannot stream #{inspect(other)}"}
    end
  end

  defp streamed(args) do
    cond do
      Keyword.has_key?(args, :store) or Keyword.has_key?(args, :write) ->
        {:error, "Glider.Structure.stream/3 takes no :store or :write"}

      Keyword.has_key?(args, :mixed) ->
        {:error, "Glider.Structure.stream/3 takes partial: true, not :mixed"}

      true ->
        limit(args)
    end
  end

  # A later slice of one answer is about what the first was: the same
  # keeping and revision, and, for an answer read from the graph, the same
  # freshness (each slice function already refuses the cases it can see;
  # this catches any change of the end row's facts between slices).
  defp same(%{kept: k, revision: r, fresh: f}, %{kept: k, revision: r, fresh: f}), do: :ok

  defp same(%{kept: k} = first, %{kept: k, revision: r}) when k != nil and r == first.revision,
    do: :ok

  defp same(%{kept: k} = first, _now) when k != nil,
    do: {:error, %Replaced{kept: k, revision: first.revision, message: nil}}

  defp same(first, _now),
    do: {:error, %Glider.Moved{procedure: "structure", revision: first.revision}}

  # ------------------------------------------------------------ private

  defp slice(db, procedure, args, budget, expect) do
    with {:ok, a} <- sliced(db, procedure, args, budget, expect) do
      {:ok,
       %Slice{
         rows: Procedure.maps(a.columns, a.rows),
         complete: a.end.complete,
         after: a.end.next,
         kept: a.end.kept,
         revision: a.end.revision,
         fresh: a.end.fresh,
         message: a.message
       }}
    end
  end

  # What an answer reads (the table in the moduledoc): `:kept` (the rows of
  # one keeping of a kept record only), `:graph` (computed from the graph as
  # it is now) or `:both` (a kept record, and rows worked out from the graph
  # now: a dictionary's instances, identities read from the nodes).
  defp reads(args, :always), do: if(Keyword.has_key?(args, :identity), do: :both, else: :kept)

  defp reads(args, :colors) do
    if by_colors?(args) and is_binary(Keyword.get(args, :colors)),
      do: reads(args, :always),
      else: :graph
  end

  defp reads(args, :dictionary),
    do: if(is_binary(Keyword.get(args, :dictionary)), do: :both, else: :graph)

  defp by_colors?(args), do: Keyword.get(args, :by) in [:colors, :colours, "colors", "colours"]

  @hierarchy [:types, :dir, :labels, :min_nodes, :min_count, :max_nodes, :identity]

  # Options the engine would ignore in this combination are refused before
  # anything is sent, saying which option is missing or does nothing.
  defp expand_options("q." <> _), do: [:fresh, :after, :limit, :mixed]
  defp expand_options("q-" <> _), do: @partition ++ [:after, :limit, :mixed]
  defp expand_options(_), do: @expand

  defp effective({:expand, "q." <> _}, _args), do: :ok
  defp effective({:expand, "q-" <> _}, _args), do: :ok

  defp effective(:quotient, args) do
    cond do
      args[:name] -> none(args, [:store | @partition], "quotient/2 reading a kept quotient")
      args[:store] -> none(args, [:after, :limit, :text, :fresh], "quotient/2 keeping a quotient")
      true -> none(args, [:fresh], "quotient/2 computing a quotient")
    end
  end

  defp effective(:classes, args) do
    kept? = is_binary(Keyword.get(args, :colors))

    cond do
      kept? and not by_colors?(args) ->
        {:error,
         "Glider.Structure.classes/2: colors: names a kept colouring only with by: :colors; " <>
           "add by: :colors (without it the classes are by neighbours, and colors: does nothing)"}

      Keyword.has_key?(args, :fresh) and not kept? ->
        none(
          args,
          [:fresh],
          "classes/2 without a kept colouring (fresh: applies to colors: only)"
        )

      kept? ->
        none(
          args,
          [:labels, :keys, :types, :dir, :depth, :props],
          "classes/2 over a kept colouring"
        )

      by_colors?(args) ->
        none(args, [:keys], "classes/2 by colours")

      true ->
        none(args, [:depth, :props], "classes/2 by neighbours")
    end
  end

  defp effective({:expand, "chain:" <> _}, args),
    do: none(args, [:root, :dictionary, :fresh], "expand/3 of a chain")

  defp effective(_procedure, args) do
    if is_binary(Keyword.get(args, :dictionary)) do
      none(
        args,
        @hierarchy,
        "a call given dictionary: (the kept dictionary's own hierarchy applies)"
      )
    else
      none(args, [:fresh], "a call without dictionary: (fresh: applies only to a kept record)")
    end
  end

  defp none(args, keys, what) do
    case Enum.filter(keys, &Keyword.has_key?(args, &1)) do
      [] ->
        :ok

      given ->
        {:error,
         "Glider.Structure: #{Enum.map_join(given, ", ", &inspect/1)} does nothing in #{what}; leave it out"}
    end
  end

  # One statement. A call that keeps or writes nothing is a probe: inside a
  # caller's transaction its refusal does not abort the transaction. A
  # question the engine does not answer is the distinct struct for its
  # reason. Unless `mixed: true`:
  #   * an answer computed from the graph (`:graph`) whose slice read another
  #     state than its first (the engine's `fresh: "stale"`) is `Moved`;
  #   * a continuation of an answer that reads a kept record and the graph
  #     (`:both`) is `StaleRecord` unless the record is fresh, since only
  #     then is the graph known to be as it was at the first slice (a fresh
  #     record means no node or edge has changed since it was kept); a
  #     stream that began fresh turns it into `Moved`.
  # A kept record asked for with `fresh: :require` that is not fresh in
  # this slice is `Stale`.
  defp sliced(db, procedure, args, budget, reads) do
    {mixed, args} = Keyword.pop(args, :mixed, false)
    writes? = Keyword.get(args, :store) != nil or Keyword.get(args, :write) != nil
    expect = if reads == :graph, do: :computed, else: :kept
    opts = [max_rows: @max_rows, probe: not writes?, expect: expect] ++ budget
    require? = Keyword.get(args, :fresh) in [:require, "require"]
    continued? = Keyword.get(args, :after) != nil

    case Procedure.sliced(db, procedure, args, opts) do
      {:ok, %{end: %{answered: false, reason: :moved} = e}}
      when mixed != true and reads == :both ->
        {:error, %StaleRecord{procedure: procedure, kept: e.kept, revision: e.revision}}

      {:ok, %{end: %{answered: false} = e, message: message}} ->
        {:error, cannot(e, message, procedure)}

      {:ok, %{end: %{kept: k, fresh: f} = e, message: message}}
      when k != nil and f != :fresh and require? ->
        {:error, %Stale{kept: k, revision: e.revision, fresh: f, message: message}}

      {:ok, %{end: %{fresh: :stale} = e}} when mixed != true and reads == :graph ->
        {:error, %Glider.Moved{procedure: procedure, revision: e.revision}}

      {:ok, %{end: %{fresh: f} = e}}
      when mixed != true and reads == :both and continued? and f != :fresh ->
        {:error, %StaleRecord{procedure: procedure, kept: e.kept, revision: e.revision}}

      other ->
        other
    end
  end

  defp cannot(%{reason: :stale} = e, message, _procedure),
    do: %Stale{kept: e.kept, revision: e.revision, fresh: e.fresh, message: message}

  defp cannot(%{reason: :replaced} = e, message, _procedure),
    do: %Replaced{kept: e.kept, revision: e.revision, message: message}

  defp cannot(%{reason: :keep_again} = e, message, _procedure),
    do: %KeepAgain{kept: e.kept, revision: e.revision, message: message}

  defp cannot(%{reason: :moved} = e, _message, procedure),
    do: %Glider.Moved{procedure: procedure, revision: e.revision}

  defp cannot(e, _message, procedure),
    do: "#{procedure} gave a reason that is not a kept record's: #{e.reason}"

  # One plan statement; a fresh: :require refusal comes back as data in its
  # end row.
  defp total(db, args, budget) do
    with {:ok, a} <- sliced(db, "structure.plan", args, budget, :both) do
      case Enum.find(Procedure.maps(a.columns, a.rows), &(&1["kind"] == "total")) do
        nil -> {:error, "structure.plan gave no total row"}
        total -> {:ok, total, a.end}
      end
    end
  end

  defp limit(args), do: Procedure.positive(Keyword.get(args, :limit), "limit:")

  defp ids(nil), do: :ok

  defp ids(list) when is_list(list) do
    if Enum.all?(list, &(is_integer(&1) and &1 >= 0)),
      do: :ok,
      else: {:error, "nodes: must be a list of node ids, got: #{inspect(list)}"}
  end

  defp ids(other), do: {:error, "nodes: must be a list of node ids, got: #{inspect(other)}"}

  defp props_map(%{"props" => props} = row) when is_list(props),
    do: %{row | "props" => Map.new(props, fn [k, v] -> {k, v} end)}

  defp props_map(row), do: row

  defp colouring(m) do
    %Colouring{
      name: m["name"],
      kept: m["kept"],
      revision: m["revision"],
      fresh: m["fresh"],
      depth: m["depth"],
      stable: m["stable"],
      nodes: m["nodes"],
      colors: m["colors"],
      code: m["code"],
      args: args_json(m["args"])
    }
  end

  defp dictionary(m) do
    %Dictionary{
      name: m["name"],
      kept: m["kept"],
      revision: m["revision"],
      fresh: m["fresh"],
      hash: m["hash"],
      templates: m["templates"],
      patterns: m["patterns"],
      bytes: m["bytes"],
      tokens: m["tokens"],
      code: m["code"],
      args: args_json(m["args"]),
      stored_bytes: m["stored_bytes"]
    }
  end

  defp args_json(nil), do: nil

  defp args_json(text) when is_binary(text) do
    :json.decode(text)
  rescue
    _ -> text
  end
end
