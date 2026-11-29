defmodule Glider.Moved do
  @moduledoc """
  An answer in slices that reads the graph as it is now could not be
  continued as an answer about one state: the database moved after its
  first slice, so its slices would describe two states.

  It comes from the engine itself (its reason `moved`) when a
  continuation of a list worked out from the graph at each call
  (`templates/2` in every form, `classes/2`, `paths/2` of patterns,
  `plan/2`'s candidates, `expand/3` of a chain) finds the graph changed;
  and from this library for other answers computed in the call (`Glider.Check.run/2`, and
  `Glider.Structure`'s colours, classes, templates, paths, plan and expand
  without a kept record), and from a stream of an answer that reads a kept
  record and the graph together (`templates/2`, `expand/3` and `plan/2`
  given `dictionary:`, `read/3` and `classes/2` given `identity:`) whose
  record was fresh at its first slice and is not at a later one. An answer
  of that kind whose record was not fresh to begin with is
  `Glider.Structure.StaleRecord` instead: nothing need have moved, but one
  state cannot be shown. It is returned as
  `{:error, %Glider.Moved{}}` by a call continued with `after:`, and
  raised by a stream's answer.

  ## What counts as moved

  Any committed write to the database after the first slice: a node, an
  edge, a property, an index, and also another extension's records or this
  extension's own, such as another colouring or dictionary being kept or
  dropped. A write that changes nothing, a read, and a transaction rolled
  back do not count. (For an answer about a kept record, the record's own
  freshness decides: with the `changes` journal installed only a node or
  an edge change makes it stale.) On a database that another process
  writes all the time, an answer of more than one slice will almost always
  have moved.

  ## What to do, in order of preference

    1. **Keep it, then read what was kept.** One statement computes and
       keeps the whole answer, and the kept record is then read in slices
       as one keeping, however the graph moves meanwhile, each answer
       saying how fresh the record is:

           {:ok, _} = Glider.Structure.colors(db, depth: 4, store: "designs")
           {:ok, answer} = Glider.Structure.stream(db, {:read, "designs"})
           rows = Enum.to_list(answer)          # answer.fresh says how it stands

       This route is for colours and classes by colour: a kept colouring
       is read as kept rows alone. A dictionary's instances, and anything
       read with `identity:`, are worked out from the graph at each slice,
       and `Glider.Check.run/2` and paths cannot be kept: use route 2.
    2. **Read it inside a transaction.** `Glider.transaction/2` holds the
       handle for the whole answer, so no other process writes until it
       ends. Every other caller of the handle waits that long, in line, in
       the order it came (a waiting process holds no scheduler, so the
       transaction runs as fast with a thousand of them waiting as with
       none); a caller still waiting for it after 60 s gets "timed out
       waiting for another process's transaction" (`config :glider_ex,
       transaction_wait:` sets the limit). So keep such an answer short on
       a handle many processes use.



           {:ok, rows} =
             Glider.transaction(db, fn ->
               {:ok, answer} = Glider.Structure.stream(db, :colors)
               Enum.to_list(answer)
             end)

    3. **Accept a mixed answer by name**: `mixed: true` on a call continued
       with `after:`, or `partial: true` on a stream, whose slices then say
       `fresh: :stale`. This can give a mixed answer only for
       `colors/2`, `paths(kind: :chains)`, `expand/3` of a template and
       `Glider.Check.run/2` (answers keyed by an id, which go on across a
       change). Over a list worked out from the graph at each call
       (`templates/2` in every form, `classes/2`, `paths/2` of patterns,
       `plan/2`'s candidates, `expand/3` of a chain) the engine itself
       refuses a continuation after a change (its reason `moved`, which
       this library gives as `Glider.Moved` whatever `mixed:` says): the
       place a cursor names cannot be found again in another list (a partial stream ends with the `Glider.Moved`).
       For those, ask in one slice (a larger `limit:`) or use route 2.

    * `procedure` - the engine procedure.
    * `revision` - the committed revision at the answer's first slice (or
      the kept record's revision).
  """
  defexception [:procedure, :revision]

  @type t :: %__MODULE__{procedure: String.t(), revision: non_neg_integer() | nil}

  @impl true
  def message(%__MODULE__{procedure: p, revision: r}) do
    "#{p}: the database moved after this answer's first slice (at revision #{r}): any " <>
      "committed write counts, other kept records included, so its slices would describe " <>
      "two states. To get one state: keep the answer (store:) and read the kept record; " <>
      "or read it inside Glider.transaction/2 (other users of the handle wait in line " <>
      "until it ends); " <>
      "or accept a mixed answer with mixed: true (partial: true for a stream)"
  end
end
