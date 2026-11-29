defmodule Glider.Structure.Stale do
  @moduledoc """
  A kept colouring or dictionary was asked for with `fresh: :require` and
  is not known to be fresh, so the engine did not answer from it (the
  reason `stale` in its end row). Compute it again (`store:`), or ask with
  `fresh: :report`.

  Data, not a failure: returned as `{:error, %Glider.Structure.Stale{}}`,
  and the last element of a `Glider.Structure.stream/3`; never raised by
  this library, and inside a transaction it leaves the transaction as it
  was.

    * `kept` - which keeping of the record.
    * `revision` - the revision it was made at.
    * `fresh` - how it stands (`:stale` or `:unknown`).
    * `message` - the engine's account, for people.
  """
  defexception [:kept, :revision, :fresh, :message]

  @type t :: %__MODULE__{
          kept: String.t() | nil,
          revision: non_neg_integer() | nil,
          fresh: :stale | :unknown | nil,
          message: String.t() | nil
        }

  @impl true
  def message(%__MODULE__{kept: kept, revision: rev, message: text}) do
    "the kept record #{kept} (revision #{rev}) is not fresh and fresh: :require was asked" <>
      if(text, do: ": " <> text, else: "")
  end
end
