# Glider

Elixir bindings for [glider](../glider), an embeddable property-graph database
with built-in graph algorithms, linked into the BEAM as a Rustler NIF.

No server, no port process, no socket. A query is a function call.

```elixir
{:ok, db} = Glider.open()

{:ok, _} =
  Glider.run(db, "CREATE (a:Person {name:\"Ada\"})-[:KNOWS {since:2019}]->(b:Person {name:\"Bob\"})")

{:ok, r} = Glider.query(db, "MATCH (a)-[r:KNOWS]->(b) RETURN a, r, b")

[%Glider.Node{labels: ["Person"], props: %{"name" => "Ada"}},
 %Glider.Rel{type: "KNOWS", props: %{"since" => 2019}},
 %Glider.Node{props: %{"name" => "Bob"}}] = hd(r.rows)
```

## Install

```elixir
def deps do
  [{:glider_ex, path: "../glider_ex"}]
end
```

Building needs a Rust toolchain; the glider engine itself has no dependencies,
and Rustler is added only here — which is exactly why these bindings live
outside the glider tree.

```sh
mix deps.get
mix compile
mix test
```

## API

| | |
|---|---|
| `Glider.open/1` | a throwaway in-memory graph, optionally capped (`max_memory:`) |
| `Glider.open/2` | open or create a file: `sync:`, `cache_size:`, `work_mem:`, `checkpoint:` |
| `Glider.query/3` | typed result: columns, rows, graph projection |
| `Glider.query!/3` | same, raising `Glider.Error` |
| `Glider.all/3`, `Glider.one/3` | just the rows, shaped by a `Glider.Query`'s `return` |
| `Glider.run/3`, `Glider.run!/3` | run for effect, returns entities touched |
| `Glider.graph/3` | just the `%{nodes: _, edges: _}` projection |
| `Glider.transaction/2`, `Glider.rollback/2` | group statements; abandon them |
| `Glider.schema/1` | labels, relationship types, indexes, with counts |
| `Glider.extensions/1`, `create_extension/2`, `drop_extension/2` | engine extensions this build has and this database installed |
| `Glider.expand/3` | neighbours of one node, both directions |
| `Glider.import_jsonl/2`, `Glider.export_jsonl/1` | bulk load and dump |
| `Glider.stats/1` | node, edge, label and index counts, with the revision and generation |
| `Glider.revision/2`, `Glider.generation/2` | has the graph changed since I last looked: its revision and lineage |
| `Glider.health/2` | one cheap call before relying on a graph: revision, counts, memory, extensions, the change journal, read errors |
| `Glider.Changes` | what changed since a revision: `install/2`, `since/3`, `stream/3`, `status/2`, `release/3`, `cap/3` |
| `Glider.Check` | is the graph whole: `install/1`, `run/2`, `stream/2` |
| `Glider.Structure` | which nodes are built alike and which shapes repeat: `colors/2`, `classes/2`, kept colourings (`read/3`, `stored/2`, `drop/3`), `templates/2`, `expand/3`, `paths/2`, `plan/2`, kept dictionaries (`dictionaries/2`, `drop_dictionary/3`), `stream/3` |
| `Glider.Structure.compact/4`, `dictionary_text/3` | a selection of nodes in the compact notation `glider-compact/1`, written with a kept dictionary, and the dictionary's own text |
| `Glider.checkpoint/1` | fold the write-ahead log into the pages |
| `Glider.poll_replication/1` | serve a replicator's request on an idle handle |
| `Glider.close/1` | release the graph and its file lock |

Everything fallible returns `{:ok, _}` or `{:error, reason}`; the bang
variants, `all/3` and `one/3` raise `Glider.Error` instead. Every query
function takes a string or a `Glider.Query`, and a query-first call works too,
so a pipeline can end in `|> Glider.all(db)`.

## Parameters

Pass values as `$name` parameters instead of splicing them into the text. They
are substituted as literals, so a value can never change the query:

```elixir
Glider.all(db, "MATCH (p:Person) WHERE p.age > $min RETURN p.name", min: 30)
```

Nesting is limited to 64 levels, as glider limits it (its README, "Limits"):
a list parameter nested deeper is refused before it reaches the engine, and
a statement nested deeper (parentheses, nested lists, `NOT` or `-` chains,
subscripts, nested calls) is an `{:error, _}`, never a crash of the VM.
Long `AND` chains, sums, lists and many patterns are not deep and have no
such limit.

## Composable queries

`Glider.Query` builds queries the way Ecto does: small functions that take a
query and return a new one, with `^` pinning Elixir values as parameters.
Patterns stay Cypher; conditions, projections and ordering are Elixir
expressions, checked when your code compiles.

```elixir
import Glider.Query

people = match("(p:Person)")
adults = people |> where(p.age >= 18)

adults
|> match("(p)-[:KNOWS]->(f:Person)")
|> where(f.country == ^country and not is_nil(f.email))
|> return(name: p.name, friends: count(f))
|> order_by(desc: :friends)
|> limit(10)
|> Glider.all(db)
#=> [%{name: "Ada", friends: 12}, ...]
```

`return/2` decides the row shape: one expression gives values, a list gives
lists, a tuple gives tuples, a keyword list gives maps. Writes and algorithms
use the same style:

```elixir
Glider.run!(db, create(vertex(:p, "Person", name: "Ada", age: 36)))

match("(a:Person {name: $a}), (b:Person {name: $b})", a: "Ada", b: "Bob")
|> create(edge(:a, "KNOWS", :b, since: 2020))
|> Glider.run!(db)

match("(p:Person)") |> where(p.name == ^name) |> set(p.age = ^age) |> Glider.run!(db)
match("(p:Person)") |> where(p.age < 0) |> delete(:p, detach: true) |> Glider.run!(db)

call(:pagerank, iterations: 20, top: 10) |> Glider.query!(db)
```

`Glider.Query.to_cypher/1` shows the text and parameters a query sends. Where
an expression has no Elixir spelling, `fragment("p.score * ? > 10", ^k)` drops
to raw Cypher with pinned values.

## Context for language models

`Glider.Context` wraps the engine's `context` extension: full-text search for
entry points, a relevance-ranked connected subgraph that fits a token budget,
path explanations and a schema card, in a compact text form.

```elixir
:ok = Glider.Context.install(db)
{:ok, _summary} = Glider.Context.index(db)          # optional: makes search an index lookup
{:ok, card} = Glider.Context.schema(db)             # for the system prompt

{:ok, ctx} = Glider.Context.retrieve(db, query: "Ada Lovelace", budget: 1500)
ctx.text      #=> "# context: 4 nodes, 4 edges; seeds n1\nn1:Person name=\"Ada Lovelace\" ..."
ctx.refs      #=> ["n1", "n2", "n3", "n5"]

# a follow-up spends its budget on what the model has not seen yet
{:ok, more} = Glider.Context.retrieve(db, seeds: ["n2"], seen: ctx.refs, budget: 800)
{:ok, why} = Glider.Context.paths(db, "n1", "n9")
```

The functions work in queries too: `RETURN context.card(p)`, and
`call(:"context.search", query: "...")` in `Glider.Query`. Arguments are
passed as parameters and checked against the procedure's; see glider's
`docs/EXTENSIONS.md` for all of them.

## Derived data: revision, changes, checks, structure, health

Things kept beside a graph and computed from it (embeddings that cost money,
summaries, compiled text for a model) are kept right by jobs that ask three
questions: has the graph changed since I last looked, what exactly changed,
and is the graph whole.

```elixir
# has it changed? the revision grows with every committed change, and only then
{:ok, rev} = Glider.revision(db)

# what changed? the change journal, installed once
:ok = Glider.Changes.install(db, cap: 1_000_000)

case Glider.Changes.since(db, kept_revision) do
  {:ok, %Glider.Changes.Slice{complete: true, changes: changes, complete_up_to: now}} ->
    reembed(for %{kind: :node, change: :put, id: id} <- changes, do: id)
    keep(now)

  {:ok, %Glider.Changes.Slice{complete: false, after: cursor}} ->
    # more than one slice: call again with after: cursor (opaque, as given),
    # or use stream/3

  {:error, %Glider.Changes.Unanswerable{reason: reason, oldest: oldest}} ->
    # the journal cannot say (:installed later, :released, :cap, :cleared, ...):
    # rebuild from a scan, then carry on from `oldest` or later
    rebuild_all()
end

# large answers, a slice at a time, with the handle free in between: the
# whole answer, or an exception you cannot miss
with {:ok, %Glider.Answer{watermark: next_time} = answer} <- Glider.Changes.stream(db, kept_revision) do
  try do
    answer |> Stream.chunk_every(100) |> Enum.each(&reembed/1)
    keep(next_time)
  rescue
    Glider.Changes.Unanswerable -> rebuild_all()
  end
end

# is it whole? edges, adjacency, membership, counters, indexes, derived data
:ok = Glider.Check.install(db)
{:ok, %Glider.Check.Report{findings: []}} = Glider.Check.run(db)
{:ok, run} = Glider.Check.stream(db, limit: 100_000)
run |> Stream.flat_map(& &1.findings) |> Enum.to_list()

# which nodes are the same shape? describe a selection shortly and exactly
:ok = Glider.Structure.install(db)
{:ok, %Glider.Structure.Plan{}} = Glider.Structure.plan(db, types: ["HAS_SIDE", "HAS_ELEMENT"], store: "plant")
{:ok, %{text: dictionary}} = Glider.Structure.dictionary_text(db, "plant")   # give it to a model once
{:ok, %Glider.Structure.Compact{text: text, hash: hash, kept: kept, fresh: :fresh}} =
  Glider.Structure.compact(db, station_node_ids, "plant")             # "# glider-compact/1 dictionary <hash>"

# before relying on it at all
{:ok, %Glider.Health{revision: rev, read_error: nil, changes: journal}} = Glider.health(db)
```

Everything about an answer in slices (`Glider.Changes.since/3`,
`Glider.Check.run/2` and the sliced `Glider.Structure` calls) is read from
the row the engine ends it with, in the same statement as the rows: whether
it answered and why not, whether the slice is complete, the one cursor to
continue from, for the journal the watermark it is complete up to, and for
everything else which keeping of a kept record was read (`kept`), the
revision it reflects and whether it is fresh. Nothing is read from the
engine's message, no read runs a second statement or opens a transaction,
and an end row that breaks the engine's contract is an error that says how.
A cursor is opaque: pass it back exactly as given, with the same other
options, to the same database.

The stream calls (`Glider.Changes.stream/3`, `Glider.Check.stream/2`,
`Glider.Structure.stream/3`) fetch the first slice and return
`{:ok, %Glider.Answer{}}`: the facts of the answer (which keeping of a kept
record it reads, its revision and whether it was fresh, or the journal's
watermark), handed to the caller before any row, and an enumerable of the
answer (changes, reports, rows) read lazily from then on. A first slice
that cannot be had is the call's `{:error, reason}`. However the answer is
consumed (a comprehension with a pattern, `Enum.flat_map/2`,
`Enum.reduce/3`, `Stream.take_while/2`), it gives the whole answer about
the state its facts describe, or raises: `Glider.Changes.Unanswerable`
(the journal), `Glider.Structure.Replaced` (a kept record kept again or
dropped between two slices), `Glider.Structure.Stale` (`fresh: :require`
on a record that went stale), `Glider.Moved` (an answer read from the
graph whose database moved between slices), or `Glider.Error` (a failure
such as a budget stop). The structs are exceptions carrying the engine's
facts. `Glider.Structure`'s moduledoc has the table of which call reads a
kept record, the graph now, or both.

A partial or mixed answer is given only when asked for by name:
`partial: true` on a stream yields the slices themselves (with `after`,
`kept`, `revision`, `fresh`) and ends with the struct as its last element;
`mixed: true` on a call continued with `after:` (for answers keyed by an
id: `colors`, `paths` of chains, `expand` of a template, `check.run`; over
a list worked out at each call the engine refuses a continuation after a
change itself, reason `moved`, given as `Glider.Moved`) accepts a slice of a
database that moved since the first. To carry on after a failure, start a
`partial: true` stream with `after:` set to the last slice's `after`.

What counts as moved is any committed write to the database, including
another record being kept or dropped (not a write that changes nothing, a
read, or a rolled-back transaction), so on a database written all the time
an answer of several slices read from the graph will move. The ways to one
state, in order: keep the answer (`colors(store:)`) and read the kept
record, whose rows are one keeping however the graph moves; read it inside
`Glider.transaction/2`, which makes every other user of the handle wait in
line until it ends (see "Concurrency"); or accept a mixed answer by name
(`Glider.Moved` has the examples).

An answer that reads a kept record and the graph together (a dictionary's
instances, reads with `identity:`) whose record is not fresh cannot be
shown to be about one state past its first slice:
`{:error, %Glider.Structure.StaleRecord{}}` says so, distinct from
`Glider.Moved` (keep the record again, ask in one call, or accept a mixed
answer). Options that would do nothing in a combination (`colors:` without
`by: :colors`, hierarchy options with `dictionary:`, `fresh:` without a
kept record) are refused before anything is sent.

The journal never answers "nothing changed" when it cannot answer: asked
about a revision it no longer (or never) covers, `since/3` returns
`{:error, %Glider.Changes.Unanswerable{}}` with the engine's reason
(`:not_installed`, `:installed`, `:released`, `:cap`, `:cleared`, `:reset`,
`:ahead`, `:restarting`) and the oldest revision it does cover. An empty
list of changes always means nothing changed.

Inside a transaction `since/3` and `stream/3` answer about committed
changes only: the transaction's pending writes are not listed, the
watermark is the committed revision (never a position a rollback could take
back), and a question that cannot be answered does not abort the
transaction. The watermark of an answer in slices is its first slice's, so
a change committed between two slices to an id already passed is listed by
the next question from it.

`Glider.Structure` reports and never merges. Rows are maps keyed by the
engine's column names; every read of a kept colouring or dictionary says
which keeping it read, its revision and whether it is fresh, and
`fresh: :require` refuses a stale one as data,
`{:error, %Glider.Structure.Stale{}}`. A compact text written with a kept
dictionary names it by hash, does not repeat it, and comes with the keeping
and freshness of the dictionary it used; a stale dictionary costs uses,
never truth.

`Glider.Check.run/2` reports and never repairs. With no `:checks` it runs the
six checks of the database (findings of severity `:fault`); `:duplicates`,
`:orphans` and `:required` are facts about the data (`:candidate`) and run
only when named. Each finding names the record (`"e2"`, `"n12"`, or the
label, index or counter at fault).

`Glider.health/2` runs no scan of the graph (the change journal's status
counts its own entries; `changes: false` leaves it out) and so cannot say
whether the graph is whole: that is `Glider.Check.run/2`. It reports a
storage read error the engine has recorded and not yet reported, in full,
and leaves it for the next statement to fail with; inside a transaction it
changes nothing.

Every one of these takes `:max_millis` and `:max_steps` and passes them to
the engine; procedures obey them from the engine version whose procedures
count steps. Each is a `[:glider, :query, ...]` span with `:procedure` set
(`"changes.since"`, `"check.run"`, ...). See glider's `docs/DERIVED.md` and
`docs/EXTENSIONS.md` for what the engine guarantees.

## Transactions

```elixir
{:ok, order} =
  Glider.transaction(db, fn ->
    Glider.run!(db, create(vertex(:o, "Order", ref: ref)))
    unless in_stock?(ref), do: Glider.rollback(db, :out_of_stock)
    ref
  end)
```

A transaction belongs to the calling process. Other processes using the same
handle wait until it commits or rolls back, and if the owner dies mid-way the
transaction is rolled back for it. An exception rolls back and re-raises; a
statement that fails inside the transaction aborts it, and it returns
`{:error, reason}` without committing. A nested `transaction/2` joins the
outer one.

The transaction is one the engine can see start and end (glider's
`Graph::begin()`): if the engine rolls it back itself (a failed write or
write hook, a memory graph past `max_memory`) nothing more can go into it or
commit from it, and operations that commit on their own (`COMPACT`,
`import_jsonl/2`, `import_file/3`, `write_batch/2`) are refused inside it
rather than committing its pending writes.

`BEGIN`, `COMMIT` and `ROLLBACK` sent as statement text are refused, from
every function that takes a statement: as text they would open or close the
handle's transaction for every process at once, with no owner to roll it
back.

## Types

Nodes and relationships arrive as structs. Everything else arrives as the
natural Elixir term.

```elixir
%Glider.Node{id: 1, labels: ["Person"], props: %{"name" => "Ada", "age" => 36}}
%Glider.Rel{id: 1, type: "KNOWS", from: 1, to: 2, props: %{"since" => 2019}}
```

**Property keys are binaries, never atoms.** The atom table is never garbage
collected, so turning user-controlled keys into atoms would be an unbounded
leak that eventually takes the node down. There is a test asserting this.

`result.graph` holds every entity that appeared in the rows, deduplicated, with
the endpoints of any returned relationship pulled in — so
`MATCH ()-[r]->() RETURN r` still gives you both ends without asking.

## Concurrency

A handle is safe to share between processes, but **calls against one handle are
serialised**: the engine is single-threaded, so concurrent access would be a
data race, not merely slow. Reads do not run in parallel. The test suite
hammers one handle from 16 schedulers to prove the serialisation holds.

**Waiting costs nothing but the wait.** A call that finds the handle taken
(another process's transaction open, or another call running) joins the
handle's line and waits in `receive`: it holds no scheduler, normal or
dirty, and uses no processor time. Waiters are served in the order they
came, each once; while a transaction is open its owner's own calls go ahead
of the line. So a transaction runs as fast with a thousand processes
waiting for the handle as with none, other handles are not slowed, and the
line costs a process blocked in `receive` per waiter. A waiter that is
killed leaves the line; an owner that dies has its transaction rolled back
and the next in line goes on at once.

A turn the head of the line does not take within 250 ms (it is suspended,
busy with other work, or gone; `config :glider_ex, turn_hold:` sets it) is
passed on to the next, and the head goes to the back of the line, where it
finds its place when it calls. So a handle with callers waiting is never
held by one that does not come for longer than that.

How long a call waits: by default, a wait for another process's
transaction ends after 60 s with `{:error, "timed out waiting for another
process's transaction"}` (`config :glider_ex, transaction_wait:` sets the
limit), and a wait only behind other calls (no transaction open) lasts as
long as they take. A call given `wait: milliseconds` (`query/4`, `cursor/4`,
`transaction/3`, and every function of `Glider.Changes`, `Glider.Check`,
`Glider.Structure` and `health/2`) waits at most that long in all, then gets
the same error and leaves the line. A statement's own budget
(`:max_millis`, `:max_steps`) starts when the statement starts: time spent
waiting for the handle does not count against it.

The few calls that never queue: metrics reads (`Glider.Telemetry.metrics/1`,
`prometheus/1`, `otlp_metrics/2`, `emit_db_metrics/1`) never wait, and while
a call is running they report a handle's values as the last read found them
(at open, at the latest); `close/1` waits for a running call ahead of the
line, and not for another process's transaction (it rolls it back); a
memory database's replication pass (`Glider.Replication.sync/3`, `lag/3`,
`enforce_retention/3`) waits for a running call on a thread of its own,
while the calling process waits in `receive`. `Glider.health/2` reports how
many are waiting (`waiting`).

For a supervised single writer, wrap the handle in a `GenServer`. For read
parallelism, open several handles onto separate graphs rather than sharing one.

Every call that can run long — queries, algorithms, opening a file, import,
export, checkpoints — is scheduled on a **dirty scheduler**, so a PageRank over
a large graph will not stall the VM.

## Persistence

```elixir
{:ok, db} = Glider.open("social.gldb")                   # :normal durability
{:ok, db} = Glider.open("social.gldb", sync: :always)    # fsync every commit
{:ok, db} = Glider.open("bulk.gldb", sync: :off, checkpoint: :off)
{:ok, db} = Glider.open("big.gldb", cache_size: "4G", work_mem: "1G")
{:ok, db} = Glider.open("api.gldb", cache_size: "256M", hot_size: "32M")
```

The file is a paged database with a write-ahead log beside it. It can grow far
past RAM: memory stays near `cache_size` (default 1G) however large the file
is. Commits go to the log and are folded into the pages after `checkpoint`
bytes of log (default 256M) or on `checkpoint/1`. A torn log tail is discarded
on open, so you never see a partial transaction. Only one writer may hold a
file; a second `open/2` returns `{:error, reason}` until the first calls
`close/1` or is garbage collected.

With `hot_size`, part of the cache is kept for the pages used most often, and
their list is written beside the file at each checkpoint and on close and
loaded before the next `open/2` returns: a database opened again, or restored
from a replica (whose base carries the list), answers its first lookups of
those pages from memory. `Glider.stats/1` reports `"prewarmed"` and the
other hot-set counters, `Glider.Telemetry.metrics/1` the same beside the
cache's page reads (glider's `docs/HOT.md`).

Sizes are bytes, or strings like `"256M"` and `"4G"`.

## Replication

A paged database replicates to S3, a directory or an `exec:` command as base
snapshots plus the write-ahead log (glider-stream's paged replication; see
glider's `docs/STREAM.md`), and restores from there to any point in time:

```elixir
s3 = [endpoint: "http://minio.internal:9000"]   # keys from AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY

{:ok, db} = Glider.open("app.gldb")
{:ok, %{bases_uploaded: 1}} = Glider.Replication.sync("app.gldb", "s3://graphs/app", [db: db] ++ s3)

# or keep it replicated, under a supervisor
{Glider.Replicator, path: "app.gldb", url: "s3://graphs/app", db: db, interval: 1_000, endpoint: "http://minio.internal:9000"}

{:ok, _report} = Glider.Replication.restore("s3://graphs/app", "restored.gldb", s3)
{:ok, _report} = Glider.Replication.restore("s3://graphs/app", "yesterday.gldb", [as_of: System.os_time(:second) - 86_400] ++ s3)
{:ok, back} = Glider.open("restored.gldb")                     # opening replays the log
```

A base is copied from a checkpoint the writer holds in place for the copy,
which it notices at its next commit or when polled: pass the open handle as
`db:` and the pass polls it. Each pass ships into a local spool first and
uploads what is complete (a base's `base.json` last); a failed upload stays
pending for the next pass. `generations/2`, `listing/3`, `lag/3` and
`enforce_retention/3` look at and tidy a replica; every pass emits
`[:glider, :replication, :sync]` telemetry with the bytes, bases, segments,
lag and duration.

A graph in memory replicates too, once it keeps a log. It ships the same
objects a file does, so a replica restores to either place whichever wrote
it, on the same lineage:

```elixir
{:ok, db} = Glider.open(max_memory: "4G", log: true)
{:ok, %{bases_uploaded: 1}} = Glider.Replication.sync(db, "s3://graphs/app", s3)   # the handle, not a path

{Glider.Replicator, db: db, url: "s3://graphs/app", interval: 1_000, endpoint: "http://minio.internal:9000"}

{:ok, %{db: db}} = Glider.Replication.restore("s3://graphs/app", :memory, [max_memory: "4G"] ++ s3)
{:ok, _report} = Glider.Replication.restore("s3://graphs/app", "on-disk.gldb", s3)
```

A pass holds the handle only to take what it ships — the committed pages
by reference, in about the time it takes to copy that many pointers, or
the log since the last pass — and to record that it was shipped. The upload
runs on a dirty I/O scheduler with the handle free, so other processes'
queries carry on while a base is in the air. A graph restored into memory
keeps a log that starts where the replica ended: pointed back at that
replica, it ships only what it writes from then on, with no new base. A
file restored from a replica does the same, if it is replicated again
within ten minutes of the restore (after that it takes a base).

What is in memory and not yet shipped is lost with the VM: that window is
the interval between passes. The log is held in memory until it is shipped,
up to `:log_cap` (64M by default); past it the next pass takes a new base.
A memory graph opened without `log: true` keeps no log and cannot be
replicated, and pays nothing for it.

## Upgrading

Notes for code written against earlier versions of this binding:

Waiting for a handle (since the derived-data branch at `d5f6bce`):

- A process calling a handle while another holds a transaction, or while
  another call runs, waits in `receive` instead of inside the native code:
  it holds no scheduler, and callers are served in the order they came.
  Nothing to change in calling code; a transaction no longer slows down as
  more processes wait for its handle, and the documents no longer warn
  against reading inside a transaction on a busy handle.
- The 60 s limit on waiting for another process's transaction is the same,
  with the same error, and can be set: `config :glider_ex,
  transaction_wait: milliseconds`.
- A call can bound its own wait: `wait: milliseconds` on `query/4`,
  `cursor/4`, `transaction/3` and the wrappers. A turn not taken within
  250 ms passes on (`config :glider_ex, turn_hold:`).
- Metrics reads never wait: while a call is running they report the last
  values read. `close/1` waits for a running call in line, ahead of others.
  A memory database's replication pass runs on a thread of its own.
- A statement's `:max_millis` starts when the statement starts, not when
  the call was made.
- With glider at 4a4dec1, continuing a list worked out from the graph at
  each call (`Glider.Structure.templates/2` in every form, `classes/2`,
  `paths/2` of patterns, `plan/2`'s candidates, `expand/3` of a chain)
  after the graph changed is `{:error, %Glider.Moved{}}` (the engine's
  reason `moved`), `mixed: true` or not; a `partial: true` stream ends with
  it. It used to answer, sometimes with an empty slice called complete.
- `Glider.Health` gains `waiting`, the number of processes in the handle's
  line.


From the release (`71b76d2`, before the derived-data work). `Glider.Changes`,
`Glider.Check`, `Glider.Structure`, `Glider.Moved`, `Glider.health/2`,
`revision/2` and `generation/2` are new; what changed in what was there:

- `Glider.transaction/2`: a statement that fails inside it ends it with
  `{:error, "nothing was committed: ... (<the first failure>)"}`, and every
  later statement in it is refused naming that failure. A nested
  `transaction/2` (one called while the process holds a transaction)
  returns `{:error, "nothing will be committed: ... (<the first failure>)"}`
  once a statement of the transaction has failed, where it returned
  `{:ok, _}`. A statement stopped by its budget after writing (also inside
  an extension procedure) is such a failure.
- Everything that commits on its own is refused inside a transaction
  before anything is sent, with an error that names it and says to run it
  before the transaction or after it returns, and the transaction carries
  on: `checkpoint/1` (it aborted the transaction), `import_jsonl/2`,
  `import_file/3`, `write_batch/2` (they aborted it) and a `COMPACT`
  statement (it ran and committed the transaction's pending writes).
- Extension procedures (`CALL ...`) keep `:max_millis` and `:max_steps`: a
  call that ran to its end now stops with `{:error, "statement stopped: ..."}`.
- `Glider.stats/1` carries `"revision"` and `"generation"` (two databases
  with the same graph no longer compare equal as whole maps), and
  `"integrity_error"` whenever a read error is recorded, whether or not
  `health/2` saw it first.
- A process killed while it waits to begin a transaction no longer leaves
  the handle owned by a dead process.
- Requires glider at 4a4dec1 or later: an older engine's end row has six
  fields and is refused as breaking the contract, and an engine that knows
  no `moved` answers a continuation of a list worked out at each call over
  a changed graph instead of refusing it.

From the derived-data branch as first reviewed (`3f31061`), for code
already written against it:

- `Glider.Structure.Slice.kept` was a `%Glider.Structure.Colouring{}` (set
  by `read/3` only) and is now a 16-hex string naming the keeping, set on
  every answer about a kept record; `revision` and `fresh` (an atom,
  `:fresh | :stale | :unknown`) are new fields beside it. Match the
  `Colouring` from `stored/2` by its new `kept` field.
- `Glider.Structure.Plan.kept` was a `%Glider.Structure.Dictionary{}` and
  is now a string; `revision` and `fresh` are new.
- `Glider.Structure.Compact.fresh` was a boolean and is now an atom
  (`:fresh`, `:stale`); `kept` is new.
- `Glider.Structure.Stale` had `kind`, `name` and `revision`; it now has
  `kept`, `revision`, `fresh` and `message`. A kept record that turns stale
  between two slices of an answer asked with `fresh: :require` is now
  `{:error, %Stale{}}` too.
- `Glider.Structure.Colouring` and `Glider.Structure.Dictionary` gain
  `kept`. Their `fresh` stays a boolean.
- `Glider.Structure.expand/3` returned `{:ok, [row]}` and now returns
  `{:ok, %Glider.Structure.Slice{}}` of at most 2,000 rows by default;
  continue with `after:` or use `stream(db, {:expand, of}, ...)`.
- `Glider.Structure.dictionary_text/3` returned `{:ok, text}` and now
  returns `{:ok, %{text:, kept:, revision:, fresh:}}`.
- An answer computed in the call (`colors/2`, `classes/2`, `templates/2`,
  `paths/2`, `plan/2`, `expand/3` without a kept record; `Glider.Check.run/2`)
  continued with `after:` after the database moved is now
  `{:error, %Glider.Moved{}}`; pass `mixed: true` to accept it.
- New refusals as data: `{:error, %Glider.Structure.Replaced{}}` (kept
  again or dropped between slices) and `{:error, %Glider.Structure.KeepAgain{}}`.
- Streams (`Glider.Changes.stream/3`, `Glider.Check.stream/2`,
  `Glider.Structure.stream/3`) returned an enumerable; they now fetch the
  first slice and return `{:ok, %Glider.Answer{}}` (the answer's facts and
  an enumerable of what they yielded before: changes, reports, rows) or
  `{:error, reason}` for a first slice that cannot be had (an unknown
  option too, which raised `ArgumentError`). A later slice that cannot be
  had raises the struct, now also `Replaced`, `KeepAgain` and
  `Glider.Moved`. They take `after:`, and `partial: true` yields the
  slices with the cut-off as the last element instead.
  `Structure.stream/3` refuses `store:`, `write:` and `mixed:`.
- `templates/2`, `expand/3` and `plan/2` given `dictionary:`, and `read/3`
  or `classes/2` given `identity:`, read the graph as well as the kept
  record: continued while the record is not fresh, they are
  `{:error, %Glider.Structure.StaleRecord{}}` (or, in a stream that began
  fresh, `Glider.Moved`) unless `mixed: true`.
- Options that did nothing in a combination are refused: `colors:` without
  `by: :colors` in `classes/2`, `fresh:` without a kept record, the
  hierarchy options with `dictionary:`, `root:`/`dictionary:`/`fresh:` in
  `expand/3` of a chain, `keys:` for classes by colours, `depth:`/`props:`
  for classes by neighbours.
- `Glider.Changes.release/3` returns `%{released:, more:, oldest:}` from
  the engine's row (`oldest` is new; `more` was guessed from counts).
- `Glider.Check.Report` gains `revision` and `fresh`.
- Reasons a caller of today's functions can receive: from the journal,
  `:not_installed`, `:installed`, `:released`, `:cap`, `:cleared`,
  `:ahead`, `:restarting` (and `:reset`, which the engine keeps for a lost
  journal state and no test has produced); from a kept record, `stale`,
  `replaced`, `keep_again`. Freshness `:unknown` comes only from vector
  spaces, which this library does not wrap yet.

## Writing queries in Elixir source

Use a plain string, or a heredoc sigil. **Do not use the bracket sigils**:
Elixir nests paired delimiters, so `~S[...]` and `~S(...)` both fail to *parse*
on ordinary Cypher like `-[:KNOWS]->(b)`. Prefer uppercase `~S` over `~s` so a
literal `#{...}` inside a query is not read as interpolation.

## Differences from Cypher

  * `RETURN` requires a `MATCH` — there is no bare `RETURN 1`.
  * `count()` over zero matches returns **zero rows**, not one row holding `0`.
    Use `Glider.stats/1` for a count that is always present.
  * `count(DISTINCT x)` is unsupported; `RETURN DISTINCT` works.

## Telemetry

Queries, transactions, checkpoints, imports and exports emit `:telemetry` span
events: `[:glider, :query, :start | :stop | :exception]` and so on. The
engine's own report on each statement comes with them. `:stop` carries
`rows`, `touched`, `page_reads`, `page_hits`, `page_misses` and
`engine_duration` as measurements, and `operation` (`"MATCH"`, `"CALL"`, ...),
`procedure`, `db_name` and `result` as metadata.

OpenTelemetry spans, parented under the calling process's current span. Add
`{:opentelemetry_api, "~> 1.4"}` and an SDK to your app, then:

```elixir
:ok = Glider.OpenTelemetry.setup()
```

Each statement becomes a client span named after its operation (`glider
MATCH`), with the same attributes glider's native and wasm runtimes use
(`db.system.name`, `db.operation.name`, `db.query.text`,
`db.response.returned_rows`, `glider.page.hits`, ...). A `Glider.transaction/2`
span parents the statements inside it.

Metrics:

| | |
|---|---|
| `Glider.Telemetry.emit_db_metrics/1` | `[:glider, :db]` gauges, for `:telemetry_poller` |
| `Glider.Telemetry.prometheus/1` | Prometheus text for a `/metrics` plug |
| `Glider.Telemetry.start_exporter/1` | the engine's own OTLP exporter, from `OTEL_*` env vars |
| `Glider.Telemetry.snapshot/0`, `metrics/1`, `otlp_metrics/2` | the raw numbers |

See `Glider.Telemetry` for the event catalogue, and glider's
`docs/OBSERVABILITY.md` for the names every runtime shares.

## Benchmarks

```sh
mix bench              # everything
mix bench queries      # one script
```

See `bench/README.md` for the measured findings. The three that change how you
write code against this library:

  * An indexed lookup is flat in graph size; a label scan is linear (~1.5 µs
    per node). `LIMIT` does not make a scan cheap — the engine materialises the
    whole label first.
  * `import_jsonl/2` is ~3x faster than a loop of `CREATE`s.
  * Sharing one handle across processes gets *slower* with concurrency, not
    faster. Give each reader its own graph.

## Layout

```
lib/glider.ex              public API
lib/glider/query.ex        Glider.Query, the composable query builder
lib/glider/structs.ex      %Glider.Node{}, %Glider.Rel{}, %Glider.Result{}, %Glider.Health{}
lib/glider/changes.ex      Glider.Changes, the change journal (structs in changes/)
lib/glider/check.ex        Glider.Check, integrity checks (structs in check/)
lib/glider/procedure.ex    running an engine procedure for a wrapper (private)
lib/glider/telemetry.ex    events, engine metrics, the native OTLP exporter
lib/glider/open_telemetry.ex  OpenTelemetry spans from the events
lib/glider/replication.ex  Glider.Replication: S3/dir replication and restore
lib/glider/replicator.ex   Glider.Replicator, a pass on a schedule
lib/glider/native.ex       raw NIF surface (private)
native/glider_nif/         the Rustler crate
```
