defmodule Glider.Algorithms do
  @moduledoc """
  Bounded native graph algorithms. Each call returns one page of column-keyed
  rows and its end-row facts. Pass `after:` unchanged with the same arguments.
  Check `fresh` on every page before combining results across graph revisions.
  """

  alias Glider.Procedure

  @page [:after, :limit]
  @projection [:type, :dir, :tier, :identity]
  @read [probe: true, expect: :computed]

  @doc "Louvain community assignments, or per-level modularity with `summary: true`."
  def louvain(db, opts \\ []) do
    Procedure.page(
      db,
      "louvain",
      opts,
      @page ++ @projection ++ ~w(iterations levels level summary)a,
      @read
    )
  end

  @doc "Personalised PageRank from node IDs or weighted seeds. Rows include mass, score and hops."
  def ppr(db, seeds, opts \\ []) when is_list(seeds) do
    Procedure.page(
      db,
      "ppr",
      Keyword.put(opts, :seeds, seeds),
      @page ++
        ~w(seeds weights dir type types labels alpha epsilon budget depth max_fanout normalize)a,
      @read
    )
  end

  @doc "Connect terminal IDs. Rows distinguish nodes, edges, unreached terminals and missing IDs."
  def steiner(db, nodes, opts \\ []) when is_list(nodes) do
    Procedure.page(
      db,
      "steiner",
      Keyword.put(opts, :nodes, nodes),
      @page ++ @projection ++ [:nodes],
      @read
    )
  end
end
