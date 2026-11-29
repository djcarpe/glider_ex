defmodule Glider.Moved do
  @moduledoc """
  An answer in slices that reads the graph as it is now could not be
  continued as an answer about one state: the database moved after its
  first slice, so its slices would describe two states.

  It comes from answers computed in the call (`Glider.Check.run/2`, and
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
    2. **Read it inside a transaction**, only on a handle that no more
       than a few other processes use. `Glider.transaction/2` holds the
       handle for the whole answer, so no other process writes until it
       ends. Statements, the transaction's own included, run on the BEAM's
       dirty CPU schedulers (`:erlang.system_info(:dirty_cpu_schedulers)`
       says how many: one per core by default), and a process that calls
       the handle while the transaction is open holds one of them while it
       waits. Once about that many other processes are using the handle (a
       handful on a small machine), they hold all of them, the transaction
       cannot run its next statement, and nothing moves: each waiting call
       fails after 60 s with "timed out waiting for another process's
       transaction", and callers that retry keep the stall going for as
       long as they keep coming; it has no fixed end. Do not use this route
       on a handle that more than a few other processes use. (A known limit
       of the handle, older than these functions, with its own fix to
       come.)



           {:ok, rows} =
             Glider.transaction(db, fn ->
               {:ok, answer} = Glider.Structure.stream(db, :colors)
               Enum.to_list(answer)
             end)

    3. **Accept a mixed answer by name**: `mixed: true` on a call continued
       with `after:`, or `partial: true` on a stream, whose slices then say
       `fresh: :stale`.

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
      "or, only on a handle that no more than a few other processes use, read it inside " <>
      "Glider.transaction/2 (once about as many other processes use the handle as there are " <>
      "dirty CPU schedulers, it stalls for as long as they keep calling, each call timing out " <>
      "after 60 s); " <>
      "or accept a mixed answer with mixed: true (partial: true for a stream)"
  end
end
