defmodule Glider.Structure.Replaced do
  @moduledoc """
  An answer about a kept record could not go on: the record was kept again
  or dropped since the answer's first slice (the reason `replaced`), so
  the cursor belongs to a keeping that is gone. The slices taken before
  are of the earlier keeping and are not a whole answer. Ask again from
  the start, without `after:`.

  Data, not a failure: returned as `{:error, %Glider.Structure.Replaced{}}`,
  and the last element of a `Glider.Structure.stream/3`.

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
