defmodule Glider.Structure.Replaced do
  @moduledoc """
  An answer about a kept record could not go on: the record was kept again
  or dropped since the answer's first slice (the reason `replaced`), so
  the cursor belongs to a keeping that is gone. The slices taken before
  are of the earlier keeping and are not a whole answer. Ask again from
  the start, without `after:`.

  The engine says it as data, not as a failure of the statement (inside a
  transaction it leaves the transaction as it was). A call returns it as
  `{:error, %Glider.Structure.Replaced{}}`; `Glider.Structure.stream/3`
  raises it (an exception carrying the same fields), or with
  `partial: true` gives it as its last element.

    * `kept`, `revision` - what the engine says of the record now, where it
      says it.
    * `message` - the engine's account, for people.
  """
  defexception [:kept, :revision, :message]

  @type t :: %__MODULE__{
          kept: String.t() | nil,
          revision: non_neg_integer() | nil,
          message: String.t() | nil
        }

  @impl true
  def message(%__MODULE__{message: text}) do
    "the kept record was kept again or dropped since the answer's first slice; ask again from the start" <>
      if(text, do: ": " <> text, else: "")
  end
end
