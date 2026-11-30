defmodule Glider.Structure.Slice do
  @moduledoc """
  One slice of a `Glider.Structure` answer (`colors/2`, `classes/2`,
  `read/3`, `templates/2`, `expand/3`, `paths/2`), read from the engine's end row.

    * `rows` - the procedure's rows, each a map keyed by the engine's
      column names (binaries, from data): `"id"`, `"color"` for colours,
      `"class"`, `"size"`, `"first"`, `"members"` for classes, and so on
      (see glider's `docs/EXTENSIONS.md`, "structure").
    * `complete` - `true` when this slice ends the answer.
    * `after` - `nil` on the last slice; otherwise the opaque cursor to
      pass back exactly as given as `after:`, with the same other options.
    * `kept` - for an answer about a kept record, which keeping of it was
      read (16 hex digits, the `kept` of `Glider.Structure.Colouring` or
      `Glider.Structure.Dictionary`); `nil` otherwise.
    * `revision` - with `kept`, the revision the record was made at;
      otherwise the committed revision at the answer's first slice.
    * `fresh` - `:fresh`, `:stale` or `:unknown`. With `kept`, whether the
      database has moved since in a way that matters to the record; for an
      answer computed in the call, `:stale` from the first slice that read
      another state, and on every slice after.
    * `message` - the engine's account, for people; nothing is read from it.
  """
  defstruct rows: [],
            complete: false,
            after: nil,
            kept: nil,
            revision: nil,
            fresh: nil,
            message: nil

  @type t :: %__MODULE__{
          rows: [%{String.t() => Glider.prop()}],
          complete: boolean(),
          after: String.t() | nil,
          kept: String.t() | nil,
          revision: non_neg_integer() | nil,
          fresh: :fresh | :stale | :unknown | nil,
          message: String.t() | nil
        }
end
