defmodule Glider.Structure.Compact do
  @moduledoc """
  A selection of nodes written in `glider-compact/1` with a kept
  dictionary (`Glider.Structure.compact/4`).

    * `text` - the text. Its first line names the dictionary by hash when
      any of its templates or patterns is used, and the dictionary is not
      repeated: give a reader `Glider.Structure.dictionary_text/3` once.
    * `hash` - the hash of the dictionary it was written with.
    * `dictionary` - the dictionary's name.
    * `kept` - which keeping of the dictionary was used (16 hex digits, the
      `kept` of `Glider.Structure.Dictionary`).
    * `revision`, `fresh` - the revision the dictionary was made at and
      whether it is fresh (`:fresh`, `:stale`), from the same statement as
      the text.
    * `bytes`, `tokens` - the size of the text.
    * `plain_bytes`, `plain_tokens` - the size of the same nodes written
      plainly; `saving_bytes`, `saving_tokens` the difference.
  """
  defstruct [
    :text,
    :hash,
    :dictionary,
    :kept,
    :revision,
    :fresh,
    :bytes,
    :tokens,
    :plain_bytes,
    :plain_tokens,
    :saving_bytes,
    :saving_tokens
  ]

  @type t :: %__MODULE__{
          text: String.t(),
          hash: String.t(),
          dictionary: String.t(),
          kept: String.t(),
          revision: non_neg_integer(),
          fresh: :fresh | :stale | :unknown,
          bytes: non_neg_integer(),
          tokens: non_neg_integer(),
          plain_bytes: non_neg_integer(),
          plain_tokens: non_neg_integer(),
          saving_bytes: integer(),
          saving_tokens: integer()
        }
end
