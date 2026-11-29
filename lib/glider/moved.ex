defmodule Glider.Moved do
  @moduledoc """
  An answer in slices computed in the call (`Glider.Check.run/2`, and
  `Glider.Structure`'s colours, classes, templates, paths, plan and
  expand without a kept record) could not be continued as an answer about
  one state: the database moved after its first slice, so the slices would
  describe two states (the engine's end row said `fresh: "stale"`).

  Ask again from the start for one state. A caller that accepts an answer
  about a mix of states says so with `mixed: true` (one call) or
  `partial: true` (a stream), and then gets the slices with `fresh: :stale`.

  Returned as `{:error, %Glider.Moved{}}` by a call continued with
  `after:`, and raised by a stream.

    * `procedure` - the engine procedure.
    * `revision` - the committed revision at the answer's first slice.
  """
  defexception [:procedure, :revision]

  @type t :: %__MODULE__{procedure: String.t(), revision: non_neg_integer() | nil}

  @impl true
  def message(%__MODULE__{procedure: p, revision: r}) do
    "#{p}: the database moved after this answer's first slice (at revision #{r}), so its " <>
      "slices would describe two states; ask again from the start, or pass mixed: true " <>
      "(partial: true for a stream) to accept that"
  end
end
