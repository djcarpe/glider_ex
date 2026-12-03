defmodule Glider.Embed do
  @moduledoc """
  Native structural embeddings. Install the vector and embed extensions on the graph
  before starting work. Each WL call advances the run by one bounded slice. The
  totals row is cumulative. On completion call `Glider.Vector.complete/3` to record
  the space's freshness. A replaced run returns a structured refusal.
  """

  alias Glider.Procedure

  def install(db, opts \\ []) do
    with :ok <- Glider.Vector.install(db, opts),
         {:ok, _} <-
           Procedure.statement(db, "CREATE EXTENSION IF NOT EXISTS embed", [], "embed", opts),
         do: :ok
  end

  @doc "Compute WL colour-count vectors for nodes, property groups or the whole graph."
  def wl(db, space, opts \\ []) when is_binary(space) do
    Procedure.page(
      db,
      "embed.wl",
      Keyword.put(opts, :space, space),
      ~w(space dims depth labels dir types props max_members by key prefix update otherwise after limit)a,
      expect: :kept
    )
  end

  @doc "Create FastRP node vectors using random projections."
  def fastrp(db, space, opts \\ []) when is_binary(space) do
    Procedure.page(
      db,
      "embed.fastrp",
      Keyword.put(opts, :space, space),
      ~w(space dims iterations weights self_weight normalization sparsity seed types dir labels start identity from mix update otherwise limit after)a,
      expect: :kept
    )
  end

  @doc "Blend source vectors across neighbouring nodes."
  def propagate(db, space, opts \\ []) when is_binary(space) do
    Procedure.page(
      db,
      "embed.propagate",
      Keyword.put(opts, :space, space),
      ~w(space from hops weights type_weights types dir labels update otherwise limit after)a,
      expect: :kept
    )
  end

  @doc "Pool source vectors by neighbourhood, property or graph."
  def pool(db, space, opts \\ []) when is_binary(space) do
    Procedure.page(
      db,
      "embed.pool",
      Keyword.put(opts, :space, space),
      ~w(space from by radius key prefix types dir labels identity max_members update otherwise limit after)a,
      expect: :kept
    )
  end

  @doc "Embed edges from their endpoint vectors."
  def edges(db, space, opts \\ []) when is_binary(space) do
    Procedure.page(
      db,
      "embed.edges",
      Keyword.put(opts, :space, space),
      ~w(space from op type_weight seed types update otherwise limit after)a, expect: :kept)
  end

  @doc "List outstanding runs and whether their scratch state can be resumed."
  def runs(db, opts \\ []) do
    with {:ok, [], budget} <- Procedure.split(opts, [], "embed.runs"),
         {:ok, r} <- Procedure.call(db, "embed.runs", [], budget),
         do: {:ok, Procedure.maps(r.columns, r.rows)}
  end

  @doc "Cancel a run. Vectors already written stay in the space."
  def cancel(db, space, opts \\ []) when is_binary(space) do
    with {:ok, [], budget} <- Procedure.split(opts, [], "embed.cancel"),
         {:ok, r} <- Procedure.call(db, "embed.cancel", [space: space], budget),
         do: {:ok, %{touched: r.touched, message: r.message}}
  end
end
