defmodule Glider.Answer do
  @moduledoc """
  What a stream call (`Glider.Changes.stream/3`, `Glider.Check.stream/2`,
  `Glider.Structure.stream/3`) hands back: the facts of the answer, known
  from its first slice, which the call fetches before it returns, and the
  answer itself, an `Enumerable` read lazily from then on.

      {:ok, %Glider.Answer{kept: kept, revision: rev, fresh: fresh} = answer} =
        Glider.Structure.stream(db, {:read, "designs"})

      rows = Enum.to_list(answer)

  The struct is itself enumerable, so a caller can consume it directly
  (`for row <- answer`, `Enum.flat_map/2`, `Enum.reduce/3`, ...). Whatever
  way it is consumed, it gives the whole answer about the one state these
  fields describe, or raises (see each stream function): it never ends
  early as if complete, and never hands over rows of two states, unless
  the call asked for that with `partial: true`.

    * `procedure` - the engine procedure.
    * `kept` - which keeping of a kept record the answer reads (16 hex
      digits), or `nil` for an answer that reads no kept record.
    * `revision` - with `kept`, the revision the record was made at;
      otherwise the committed revision the answer is about (for
      `Glider.Changes.stream/3`, the revision asked from).
    * `fresh` - with `kept`, whether the record was fresh (`:fresh`) or
      stale (`:stale`) when the answer began; for an answer computed from
      the graph, `:fresh` (it is about one state, or it raises). `nil` for
      the change journal.
    * `watermark` - for `Glider.Changes.stream/3`, the committed revision
      the answer is complete up to: keep it and ask from it next time.
    * `partial` - `true` when the call asked for the slices themselves
      (`partial: true`).
  """
  defstruct [:procedure, :kept, :revision, :fresh, :watermark, :items, partial: false]

  @type t :: %__MODULE__{
          procedure: String.t(),
          kept: String.t() | nil,
          revision: non_neg_integer() | nil,
          fresh: :fresh | :stale | :unknown | nil,
          watermark: non_neg_integer() | nil,
          items: Enumerable.t(),
          partial: boolean()
        }
end
