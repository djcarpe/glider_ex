defmodule Glider.Moved do
  @moduledoc """
  An answer in slices that reads the graph as it is now could not be
  continued as an answer about one state: the database moved after its
  first slice, so its slices would describe two states.

  It comes from answers computed in the call (`Glider.Check.run/2`, and
  `Glider.Structure`'s colours, classes, templates, paths, plan and expand
  without a kept record), and from answers that read a kept record and the
  graph together (`templates/2`, `expand/3` and `plan/2` given
  `dictionary:`, `read/3` and `classes/2` given `identity:`) when the
  record is not fresh at a later slice. It is returned as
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
       ends; every other user of the handle waits that long (and gives up
       after 60 s):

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
      "or read it inside Glider.transaction/2 (other users of the handle wait meanwhile); " <>
      "or accept a mixed answer with mixed: true (partial: true for a stream)"
  end
end
