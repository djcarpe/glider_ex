defmodule Glider.Vector do
  @moduledoc """
  Named vector spaces kept by the engine beside the graph. The engine owns
  storage, exact ranking and freshness; this module sends parameterized
  procedures and exposes their rows and end-row facts as Elixir data.

  Read results are `%{rows: [map()], complete: boolean(), after: cursor,
  kept: kept, revision: revision, fresh: fresh, message: message}`. Pass an
  incomplete result's `after` to `stale/3` or `spaces/2` to continue.
  A `fresh: :require` refusal returns `{:error, %{reason: :stale, ...}}`.
  """

  alias Glider.Procedure

  @definition ~w(dims metric normalized of follows labels algorithm config model model_version code at)a
  @search ~w(vector top labels min_score fresh counts probes scope_labels required_label
             scope_workspaces scope_no_workspace scope_owners include_hash)a
  @similar ~w(id key top in labels min_score fresh counts probes)a

  @doc "Install the engine's vector extension."
  def install(db, opts \\ []) do
    with {:ok, [], budget} <- Procedure.split(opts, [], "Glider.Vector.install/2"),
         {:ok, _} <-
           Procedure.statement(db, "CREATE EXTENSION IF NOT EXISTS vector", [], nil, budget),
         do: :ok
  end

  @doc "Create a named space. Its definition is immutable until dropped."
  def create(db, space, opts) when is_binary(space) do
    write(db, "create", [space: space] ++ opts, [:space | @definition])
  end

  @doc "Build the engine's persistent angular index for a cosine space."
  def index(db, space, opts \\ []) when is_binary(space),
    do: write(db, "index", [space: space] ++ opts, [:space])

  @doc "Drop a space and its vectors."
  def drop(db, space), do: write(db, "drop", [space: space], [:space])

  @doc "Put vectors for `ids:` or `keys:` in one engine transaction."
  def put(db, space, opts),
    do: write(db, "put", [space: space] ++ opts, ~w(space ids keys vectors hashes)a)

  @doc "Delete vectors for `ids:` or `keys:`."
  def delete(db, space, opts),
    do: write(db, "delete", [space: space] ++ opts, ~w(space ids keys)a)

  @doc "Count a space and record it complete when every source is current."
  def complete(db, space, opts \\ []) do
    with {:ok, r} <- call(db, "complete", [space: space] ++ opts, [:space]),
         {:ok, rows} <- rows(r, "vector.complete"),
         do: {:ok, hd(rows)}
  end

  @doc "List spaces, optionally with `counts: true`, in bounded slices."
  def spaces(db, opts \\ []), do: read(db, "spaces", opts, ~w(counts after limit)a)

  @doc "List stale, unknown and missing vectors in bounded slices."
  def stale(db, space, opts \\ []),
    do: read(db, "stale", [space: space] ++ opts, ~w(space after limit)a)

  @doc "Read vectors and their source hashes and states."
  def get(db, space, opts), do: read(db, "get", [space: space] ++ opts, ~w(space ids keys)a)

  @doc "Read stored source hashes without returning vector floats."
  def hashes(db, space, opts), do: read(db, "hashes", [space: space] ++ opts, ~w(space ids keys)a)

  @doc "Mark matching source hashes current; rows list sources needing new vectors."
  def confirm(db, space, opts),
    do: read(db, "confirm", [space: space] ++ opts, ~w(space ids keys hashes)a)

  @doc "Nearest-vector search. `probes:` selects the built angular index; omitted is exact."
  def search(db, space, opts), do: read(db, "search", [space: space] ++ opts, [:space | @search])

  @doc "Search using an existing vector, optionally in another compatible space."
  def similar(db, space, opts),
    do: read(db, "similar", [space: space] ++ opts, [:space | @similar])

  defp write(db, procedure, opts, allowed) do
    with {:ok, args, budget} <- Procedure.split(opts, allowed, "Glider.Vector.#{procedure}"),
         {:ok, r} <- Procedure.call(db, "vector.#{procedure}", args, budget),
         do: {:ok, r.message}
  end

  defp call(db, procedure, opts, allowed) do
    with {:ok, args, budget} <- Procedure.split(opts, allowed, "Glider.Vector.#{procedure}"),
         do: Procedure.call(db, "vector.#{procedure}", args, budget)
  end

  defp read(db, procedure, opts, allowed) do
    name = "vector.#{procedure}"

    with {:ok, r} <- call(db, procedure, opts, allowed),
         {:ok, answer} <- Procedure.split_end(r, name) do
      e = answer.end

      value = %{
        rows: Procedure.maps(answer.columns, answer.rows),
        complete: e.complete,
        after: e.next,
        kept: e.kept,
        revision: e.revision,
        fresh: e.fresh,
        message: answer.message
      }

      if e.answered,
        do: {:ok, value},
        else: {:error, Map.merge(value, %{reason: e.reason})}
    end
  end

  defp rows(%{columns: columns, rows: rows}, _procedure), do: {:ok, Procedure.maps(columns, rows)}
end
