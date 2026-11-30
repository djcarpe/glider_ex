defmodule Glider.Changes do
  @moduledoc """
  The engine's `changes` extension: which nodes and edges changed since a
  revision.

  Things derived from a graph and kept outside it (embeddings that cost
  money to compute, summaries, compiled text for a language model) need to
  know what to recompute after the graph changes. `Glider.revision/2` says
  whether anything did; the change journal says exactly which nodes and
  edges did, by any path (statements, transactions, imports), and nothing
  that was rolled back.

      {:ok, db} = Glider.open("kg.gldb")
      :ok = Glider.Changes.install(db)

      # when deriving: keep the revision beside what you derived
      {:ok, rev} = Glider.revision(db)

      # later: what changed since then
      case Glider.Changes.since(db, rev) do
        {:ok, %Glider.Changes.Slice{complete: true, changes: changes, complete_up_to: now}} ->
          recompute(changes)
          keep(now)

        {:ok, %Glider.Changes.Slice{complete: false, after: cursor}} ->
          # more than one slice: call again with after: cursor (as given),
          # or use stream/3, which does that for you

        {:error, %Glider.Changes.Unanswerable{reason: reason, oldest: oldest}} ->
          # the journal cannot say: rebuild from a scan of the graph,
          # then carry on from `oldest` or later
          rebuild_everything()
      end

  Each change (`Glider.Changes.Change`) says what it is about (`:node`, `:edge`,
  or `:adjacency`, the edges at a node), what happened to it last (`:put`: it
  exists, with what the graph holds now; `:drop`: it is gone) and at what
  revision. Old values are not kept: the graph has the current ones.

  ## Answers in slices, read as data

  `since/3` reads everything about a slice from the row the engine ends
  every such answer with (glider's `docs/EXTENSIONS.md`, "Answers in
  slices"): whether it could answer, whether the slice is the last, the one
  cursor to continue from, the watermark the answer is complete up to and
  the oldest revision the journal answers for. Nothing is read from the
  engine's message. A cursor is opaque: pass it back as given.

  ## When it cannot answer

  The journal is bounded: its cap forgets the oldest entries, `release/3`
  forgets entries at or below a revision, and it knows nothing from before
  it was installed or before a `CLEAR`. Asked about a revision it cannot
  answer for, `since/3` returns `{:error, %Glider.Changes.Unanswerable{}}`
  with the engine's reason and, where there is one, the oldest revision it
  does answer for; `stream/3` returns it for the first slice and raises it
  from any later one (or, with `partial: true`, ends with it as its last
  element). Neither ever gives an empty list for it: an empty list of
  changes always means nothing changed.

  ## Inside a transaction

  `since/3` and `stream/3` answer about committed changes only: the
  transaction's pending writes are not listed, the watermark is the
  committed revision, and a question that cannot be answered does not
  abort the transaction (see `since/3`).

  ## Budgets

  Every function takes `:max_millis` and `:max_steps`, the statement budget
  of `Glider.query/4`, and passes them to the engine. A procedure obeys them
  from the engine version whose procedures count steps (glider's
  `docs/DERIVED.md`, "Budgets for procedures"); before it, they are accepted
  and the procedure runs to its end.

  Every call is a `[:glider, :query, ...]` telemetry span with `:procedure`
  naming the engine procedure (`"changes.since"`, ...).
  """

  alias Glider.Changes.{Change, Slice, Status, Unanswerable}
  alias Glider.Procedure

  @max_rows 10_000

  @doc """
  Install the change journal in this database (a no-op if it already is).

  With `cap: n`, the journal holds at most `n` entries (at least 64; the
  engine's default is 1,000,000), set in the same transaction as the
  install, so the cap holds from the first write. A journal knows nothing
  from before it was installed.

      :ok = Glider.Changes.install(db, cap: 100_000)
  """
  @spec install(Glider.db(), keyword()) :: :ok | {:error, String.t()}
  def install(db, opts \\ []) do
    with {:ok, args, budget} <- Procedure.split(opts, [:cap], "Glider.Changes.install/2"),
         :ok <- cap_value(Keyword.get(args, :cap)) do
      Procedure.span(db, "changes.install", fn ->
        do_install(db, Keyword.get(args, :cap), budget)
      end)
    end
  end

  defp cap_value(nil), do: :ok
  defp cap_value(n) when is_integer(n) and n >= 64, do: :ok
  defp cap_value(n), do: {:error, "cap: must be a whole number at least 64, got: #{inspect(n)}"}

  defp do_install(db, nil, budget), do: create(db, budget)

  # The install and the cap in one transaction. Inside the caller's own,
  # both join it, and a refusal is returned, not thrown through the caller.
  defp do_install(db, cap, budget) do
    steps = fn ->
      with :ok <- create(db, budget), {:ok, _} <- cap(db, cap, budget), do: :ok
    end

    if Glider.in_transaction?(db) do
      steps.()
    else
      case Glider.transaction(db, fn ->
             case steps.() do
               :ok -> :ok
               {:error, reason} -> Glider.rollback(db, reason)
             end
           end) do
        {:ok, :ok} -> :ok
        {:error, reason} -> {:error, reason}
      end
    end
  end

  defp create(db, budget) do
    case Procedure.statement(db, "CREATE EXTENSION IF NOT EXISTS changes", [], nil, budget) do
      {:ok, _} -> :ok
      {:error, _} = error -> error
    end
  end

  @doc """
  The changes after `revision`, one slice of them.

  Options:

    * `:kinds` - only these kinds: a list of `:node`, `:edge`, `:adjacency`.
    * `:limit` - the most changes in this slice (at most and by default
      9,999).
    * `:after` - carry on from the `after` of the previous slice, passed
      back exactly as given, with the same `revision` and `:kinds`.
    * `:max_millis`, `:max_steps` - the statement budget.

  Changes come by kind (node, edge, adjacency), then id, each id once per
  kind with its latest change. Everything about the slice is read from the
  engine's end row: `complete` says whether it ends the answer, `after` is
  the cursor for the next one (an opaque value, never read or built here),
  and `complete_up_to` is the committed revision the whole answer is
  complete up to. Keep the last slice's `complete_up_to` and ask from it
  next time.

      {:ok, %Glider.Changes.Slice{complete: true, changes: [%Glider.Changes.Change{kind: :node, id: 7, change: :put}]}} =
        Glider.Changes.since(db, rev)

  ## Inside a transaction

  It may be called inside a transaction, and answers there about committed
  changes only, as if the transaction were not open: the transaction's own
  pending writes are not listed, `complete_up_to` is the committed
  revision (never a position the transaction may roll back), and a
  revision past the committed one is `:ahead`. What the transaction writes
  is listed by the next question from that watermark once it commits, and
  never if it rolls back. Nothing it does writes, and neither a question
  it cannot answer nor a refused argument aborts the caller's transaction.

  Read `revision` at commit boundaries: the revision a journal entry
  carries lies between the revision before its transaction and the one it
  committed at.

  When the journal cannot answer for `revision` (or, continuing, for the
  cursor), the result is `{:error, %Glider.Changes.Unanswerable{}}` with
  the engine's reason and the oldest revision it answers for. Any other
  failure (the extension not installed, a bad argument, a cursor from
  another question or database) is `{:error, reason}` with a string.
  Options are checked before anything is sent.
  """
  @spec since(Glider.db(), non_neg_integer(), keyword()) ::
          {:ok, Slice.t()} | {:error, Unanswerable.t() | String.t()}
  def since(db, revision, opts \\ []) when is_integer(revision) and revision >= 0 do
    with {:ok, args, budget} <-
           Procedure.split(opts, [:kinds, :limit, :after], "Glider.Changes.since/3"),
         :ok <- Procedure.positive(Keyword.get(args, :limit), "limit:"),
         {:ok, a} <-
           Procedure.sliced(
             db,
             "changes.since",
             [revision: revision] ++ args,
             [max_rows: @max_rows, probe: true] ++ budget
           ) do
      answer(a, revision)
    end
  end

  defp answer(%{end: %{answered: false} = e, message: message}, revision) do
    if e.reason in Procedure.journal_reasons() do
      {:error,
       %Unanswerable{revision: revision, reason: e.reason, oldest: e.oldest, message: message}}
    else
      {:error, "changes.since gave a reason that is not the journal's: #{e.reason}"}
    end
  end

  defp answer(%{rows: rows, end: e}, _revision) do
    with {:ok, changes} <- changes(rows) do
      {:ok,
       %Slice{
         changes: changes,
         complete: e.complete,
         after: e.next,
         complete_up_to: e.watermark
       }}
    end
  end

  defp changes(rows) do
    Enum.reduce_while(rows, {:ok, []}, fn row, {:ok, acc} ->
      with [rev, kind, id, change] when is_integer(rev) and is_integer(id) <- row,
           {:ok, kind} <- kind(kind),
           {:ok, change} <- change(change) do
        {:cont, {:ok, [%Change{revision: rev, kind: kind, id: id, change: change} | acc]}}
      else
        _ ->
          {:halt, {:error, "changes.since gave a row this binding cannot read: #{inspect(row)}"}}
      end
    end)
    |> case do
      {:ok, acc} -> {:ok, Enum.reverse(acc)}
      error -> error
    end
  end

  @doc """
  The changes after `revision`, the whole answer, read a slice at a time
  (`:limit` changes a slice). The call fetches the first slice and returns
  `{:ok, %Glider.Answer{}}`: its `watermark` is the committed revision the
  answer is complete up to (keep it, and ask from it next time), its
  `revision` the one asked from. The answer is an enumerable of
  `Glider.Changes.Change`, read lazily from then on, each slice continuing
  from the cursor the previous one's end row gave, passed back as given.
  The handle is free between slices.

  When the journal cannot answer at the first slice, the call returns
  `{:error, %Glider.Changes.Unanswerable{}}` as `since/3` does. When it
  stops answering at a later one (a `release/3` or the cap between two
  slices), consuming the answer raises `Glider.Changes.Unanswerable` (the
  struct, with its reason and `oldest`, for whoever rescues it), whatever
  way it is consumed; any other failure (a budget stop) raises
  `Glider.Error`. It never ends early as if complete.

  The watermark is the first slice's, so a change committed between two
  slices to an id already passed is not lost: the next question from the
  watermark lists it.

  Takes the options of `since/3`, and:

    * `:after` - start from a cursor a slice gave (to carry on after a
      failure, with `partial: true`).
    * `partial: true` - the answer yields the `Glider.Changes.Slice`s
      themselves, each with its `after` and `complete_up_to`, and ends with
      the `Glider.Changes.Unanswerable` as its last element (not raised)
      when the journal cannot go on: an answer that may be partial, for a
      caller that handles the cut-off itself.

  Inside a transaction it answers as `since/3` does.

      {:ok, db} = Glider.open()
      :ok = Glider.Changes.install(db)
      {:ok, rev} = Glider.revision(db)
      Glider.run!(db, "CREATE (:A), (:B)")

      {:ok, %Glider.Answer{watermark: next_time} = answer} = Glider.Changes.stream(db, rev)

      try do
        ids = for %Glider.Changes.Change{kind: :node, id: id} <- answer, do: id
        2 = length(ids)
        {:ok, ids, next_time}
      rescue
        e in Glider.Changes.Unanswerable -> {:rebuild_from_a_scan, e.oldest}
      end
  """
  @spec stream(Glider.db(), non_neg_integer(), keyword()) ::
          {:ok, Glider.Answer.t()} | {:error, Unanswerable.t() | String.t()}
  def stream(db, revision, opts \\ []) when is_integer(revision) and revision >= 0 do
    with {:ok, args, budget} <-
           Procedure.split(opts, [:kinds, :limit, :after, :partial], "Glider.Changes.stream/3"),
         :ok <- Procedure.positive(Keyword.get(args, :limit), "limit:") do
      {start, args} = Keyword.pop(args, :after)
      {partial, args} = Keyword.pop(args, :partial, false)

      fetch = fn cursor ->
        with {:ok, a} <-
               Procedure.sliced(
                 db,
                 "changes.since",
                 [revision: revision, after: cursor] ++ args,
                 [max_rows: @max_rows, probe: true] ++ budget
               ),
             {:ok, slice} <- answer(a, revision) do
          {:ok, slice, %{complete: slice.complete, next: slice.after}}
        end
      end

      Procedure.answer(
        "changes.since",
        start,
        fetch,
        fn s -> %{revision: revision, watermark: s.complete_up_to} end,
        & &1.changes,
        fn first, now ->
          if first == now,
            do: :ok,
            else:
              {:error,
               %Glider.Error{
                 message: "changes.since: the watermark changed between slices",
                 query: "changes.since"
               }}
        end,
        partial == true
      )
    end
  end

  @doc """
  The journal's state: the oldest revision it answers for and why, how many
  entries it holds and their bytes, its cap, and the database's revision.

      {:ok, %Glider.Changes.Status{oldest: 1042, why: :installed, entries: 0, cap: 1_000_000}} =
        Glider.Changes.status(db)

  The engine counts the entries by reading the journal (not the graph):
  a few milliseconds for a few hundred thousand entries.
  """
  @spec status(Glider.db(), keyword()) :: {:ok, Status.t()} | {:error, String.t()}
  def status(db, opts \\ []) do
    with {:ok, [], budget} <- Procedure.split(opts, [], "Glider.Changes.status/2"),
         {:ok, r} <- Procedure.call(db, "changes.status", [], [probe: true] ++ budget) do
      [[oldest, why, entries, bytes, cap, revision]] = r.rows

      {:ok,
       %Status{
         oldest: oldest,
         why: why(why),
         entries: entries,
         bytes: bytes,
         cap: cap,
         revision: revision
       }}
    end
  end

  @doc """
  Forget the changes at or below `below`, raising the oldest revision the
  journal answers for to it. With `limit: n`, forget at most `n` entries in
  this call. The engine's row says how many it forgot (`released`),
  whether entries at or below `below` are left because `limit:` stopped it
  (`more`), and the oldest revision the journal now answers for (`oldest`;
  `nil` when that is a position of the open transaction).

      {:ok, %{released: 1200, more: false, oldest: ^rev}} = Glider.Changes.release(db, rev)
  """
  @spec release(Glider.db(), non_neg_integer(), keyword()) ::
          {:ok, %{released: non_neg_integer(), more: boolean(), oldest: non_neg_integer() | nil}}
          | {:error, String.t()}
  def release(db, below, opts \\ []) when is_integer(below) and below >= 0 do
    with {:ok, args, budget} <- Procedure.split(opts, [:limit], "Glider.Changes.release/3"),
         {:ok, r} <- Procedure.call(db, "changes.release", [below: below] ++ args, budget) do
      case {r.columns, r.rows} do
        {["released", "more", "oldest"], [[released, more, oldest]]} ->
          {:ok, %{released: released, more: more, oldest: oldest}}

        _ ->
          {:error, "changes.release gave no row of released, more and oldest"}
      end
    end
  end

  @doc """
  Bound the journal to `entries` entries (at least 64). Lowering the cap
  forgets the oldest entries at once and raises the oldest revision it
  answers for; returns how many were forgotten.

      {:ok, 0} = Glider.Changes.cap(db, 100_000)
  """
  @spec cap(Glider.db(), pos_integer(), keyword()) ::
          {:ok, non_neg_integer()} | {:error, String.t()}
  def cap(db, entries, opts \\ []) when is_integer(entries) do
    with {:ok, [], budget} <- Procedure.split(opts, [], "Glider.Changes.cap/3"),
         {:ok, r} <- Procedure.call(db, "changes.cap", [entries: entries], budget) do
      {:ok, max(r.touched - 1, 0)}
    end
  end

  # ------------------------------------------------------------------ private

  # Fixed vocabularies of the engine: mapped by table, never String.to_atom.
  defp kind("node"), do: {:ok, :node}
  defp kind("edge"), do: {:ok, :edge}
  defp kind("adjacency"), do: {:ok, :adjacency}
  defp kind(_), do: :error

  defp change("put"), do: {:ok, :put}
  defp change("drop"), do: {:ok, :drop}
  defp change(_), do: :error

  defp why("installed"), do: :installed
  defp why("released"), do: :released
  defp why("cap"), do: :cap
  defp why("cleared"), do: :cleared
  defp why("reset"), do: :reset
  defp why(other), do: other
end
