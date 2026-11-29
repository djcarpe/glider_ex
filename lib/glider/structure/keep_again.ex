defmodule Glider.Structure.KeepAgain do
  @moduledoc """
  A kept colouring written by an earlier build records nothing of what it
  holds, so the engine answers from it only whole, and this answer does
  not fit in one slice (the reason `keep_again`; no cursor is given). Keep
  it again (`Glider.Structure.colors/2` or `plan/2` with `store:`), then
  read it in slices.

  Data, not a failure: returned as `{:error, %Glider.Structure.KeepAgain{}}`,
  and the last element of a `Glider.Structure.stream/3`.

    * `kept`, `revision` - the keeping and its revision, where the engine
      says them.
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
    "the kept record was written by an earlier build and must be kept again to be read in slices" <>
      if(text, do: ": " <> text, else: "")
  end
end
