defmodule Glider.Structure.StaleRecord do
  @moduledoc """
  An answer that reads a kept record and the graph together
  (`templates/2`, `expand/3` and `plan/2` given `dictionary:`; `read/3` and
  `classes/2` given `identity:`) cannot be continued past one slice as an
  answer about one state, because the record is not fresh: once a record
  is stale, its answers cannot show whether the graph changed between two
  slices. Nothing need have been written during the answer; the record was
  already stale when it began (or turned stale since).

  This is not `Glider.Moved`, which says the database moved during the
  answer. What to do:

    1. Keep the record again (`Glider.Structure.plan/2` or `colors/2`
       with `store:`), so that it is fresh, then ask again.
    2. Ask in one call, with a `limit:` large enough for the whole answer:
       a single statement is one state.
    3. Accept a mixed answer by name: `mixed: true` on a call continued
       with `after:`, or `partial: true` on a stream.

  Returned as `{:error, %Glider.Structure.StaleRecord{}}` by a call
  continued with `after:` and by `Glider.Structure.stream/3` (before any
  row, when the answer does not fit in its first slice), and raised by an
  answer that turns stale between slices only if it began stale.

    * `procedure` - the engine procedure.
    * `kept` - which keeping of the record.
    * `revision` - the revision it was kept at.
  """
  defexception [:procedure, :kept, :revision]

  @type t :: %__MODULE__{
          procedure: String.t(),
          kept: String.t() | nil,
          revision: non_neg_integer() | nil
        }

  @impl true
  def message(%__MODULE__{procedure: p, kept: k, revision: r}) do
    "#{p}: the kept record #{k} (revision #{r}) is not fresh, so an answer that also reads " <>
      "the graph cannot be shown to be about one state past its first slice. Keep the record " <>
      "again (store:) and ask again; or ask in one call with a limit: that fits the whole " <>
      "answer; or accept a mixed answer with mixed: true (partial: true for a stream)"
  end
end
