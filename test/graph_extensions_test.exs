defmodule Glider.GraphExtensionsTest do
  use ExUnit.Case, async: true
  alias Glider.{Algorithms, Embed, Structure, Vector}
  alias Glider.Structure.{Replaced, Stale}

  setup do
    {:ok, db} = Glider.open()
    :ok = Glider.Changes.install(db)
    :ok = Structure.install(db)
    Glider.run!(db, "CREATE (:Task {kind: 'read'})-[:NEEDS]->(:Task {kind: 'write'})")
    Glider.run!(db, "CREATE (:Agent)")
    %{db: db}
  end

  test "computed partitions preserve values, and handles expand with the same partition", %{
    db: db
  } do
    opts = [by: :property, key: "kind"]
    assert {:ok, %{rows: rows, kept: nil, fresh: :fresh}} = Structure.quotient(db, opts)
    assert [%{"edges" => 1, "handle" => edge}] = Enum.filter(rows, &(&1["kind"] == "edge"))

    assert {:ok, %{rows: [%{"kind" => "edge", "type" => "NEEDS"}]}} =
             Structure.expand(db, edge, opts)

    assert {:ok, stream} = Structure.stream(db, :quotient, [limit: 1] ++ opts)
    assert Enum.to_list(stream) == rows

    assert {:ok, %{rows: coloured}} =
             Structure.quotient(db, by: :colors, depth: :stable, max_depth: 2, label: "Task")

    assert Enum.any?(coloured, &(&1["kind"] == "class" and &1["split"] == true))
  end

  test "kept rows, text, lossy plan and expansion use the native keeping", %{db: db} do
    assert {:ok, %{rows: [%{"nodes" => 3, "kept" => kept}]}} =
             Structure.quotient(db, store: "work")

    assert {:ok, [%{"kept" => ^kept}]} = Structure.quotients(db)

    assert {:ok, %{rows: [%{"handle" => handle}], after: cursor, kept: ^kept}} =
             Structure.quotient(db, name: "work", limit: 1)

    assert is_binary(cursor)
    assert {:ok, %{complete: true}} = Structure.quotient(db, name: "work", after: cursor)
    assert {:ok, %{rows: [line | _]}} = Structure.quotient(db, name: "work", text: true)

    assert Enum.any?(
             Map.values(line),
             &(is_binary(&1) and String.contains?(&1, "glider-compact/2"))
           )

    assert {:ok, plan} = Structure.plan(db, quotient: "work", text: :quotient)
    assert Enum.any?(plan.candidates, &(&1["kind"] == "quotient"))
    Glider.run!(db, "CREATE (:Task)")
    assert {:error, %Stale{kept: ^kept}} = Structure.quotient(db, name: "work", fresh: :require)
    assert {:ok, %{fresh: :stale, rows: members}} = Structure.expand(db, handle, fresh: :report)
    assert length(members) == 3
    assert {:ok, _} = Structure.quotient(db, store: "work")
    assert {:error, %Replaced{}} = Structure.quotient(db, name: "work", after: cursor)
    assert {:error, %Replaced{}} = Structure.expand(db, handle)
    assert :ok = Structure.drop_quotient(db, "work")
    assert {:ok, []} = Structure.quotients(db)
  end

  test "WL advances the same run and space completion is explicit", %{db: db} do
    assert :ok = Embed.install(db)
    opts = [by: :graph, dims: 16, depth: 1]

    assert {:ok, %{complete: false, after: next, kept: kept, fresh: :stale}} =
             Embed.wl(db, "shape", [limit: 1] ++ opts)

    assert {:ok, [%{"space" => "shape", "can_carry_on" => true}]} = Embed.runs(db)

    assert {:ok, %{complete: true, after: nil, kept: ^kept, fresh: :unknown, rows: [totals]}} =
             Embed.wl(db, "shape", [after: next] ++ opts)

    assert totals["written"] == 1
    assert totals["calls"] == 2
    assert {:ok, %{"complete" => true}} = Vector.complete(db, "shape")
    assert {:ok, %{rows: [%{"vector" => vector}]}} = Vector.get(db, "shape", keys: ["graph"])
    assert length(vector) == 16
  end

  test "native FastRP can feed propagation, pooling and edge embeddings", %{db: db} do
    :ok = Embed.install(db)
    assert {:ok, %{complete: true}} = Embed.fastrp(db, "shape", dims: 16)
    assert {:ok, %{"complete" => true}} = Vector.complete(db, "shape")

    for {run, name, opts} <- [
          {&Embed.propagate/3, "near", [hops: 1]},
          {&Embed.pool/3, "whole", [by: :graph]},
          {&Embed.edges/3, "links", [op: :mean]}
        ] do
      assert {:ok, %{fresh: :unknown, rows: [%{"written" => written}]}} =
               run.(db, name, [from: "shape"] ++ opts)

      assert written > 0
    end
  end

  test "a cancelled WL cursor returns a structured refusal", %{db: db} do
    :ok = Embed.install(db)
    assert {:ok, %{after: cursor}} = Embed.wl(db, "shape", limit: 1)
    assert {:ok, %{touched: 1}} = Embed.cancel(db, "shape")

    assert {:error, %{reason: :replaced, after: nil, rows: []}} =
             Embed.wl(db, "shape", after: cursor)
  end

  test "WL rejects changed options and updates a finished node embedding", %{db: db} do
    :ok = Embed.install(db)
    opts = [dims: 16, props: ["kind"]]
    assert {:ok, %{after: cursor}} = Embed.wl(db, "shape", [limit: 1] ++ opts)
    assert {:error, message} = Embed.wl(db, "shape", dims: 32, after: cursor)
    assert is_binary(message)
    assert {:ok, %{complete: true}} = Embed.wl(db, "shape", [after: cursor] ++ opts)
    Glider.run!(db, "MATCH (n:Task) SET n.kind = 'plan'")

    assert {:ok, %{rows: [%{"mode" => "update", "recomputed" => count}]}} =
             Embed.wl(db, "shape", [update: true] ++ opts)

    assert count >= 2
  end

  test "PPR and Steiner cursors reproduce the whole result", %{db: db} do
    for call <- [&Algorithms.ppr(db, [[1, 0.5]], &1), &Algorithms.steiner(db, [1, 2, 999], &1)] do
      assert {:ok, %{rows: whole}} = call.([])
      assert {:ok, %{after: cursor, rows: [first]}} = call.(limit: 1)
      assert is_binary(cursor)
      assert {:ok, %{rows: rest, complete: true}} = call.(after: cursor)
      assert [first | rest] == whole
    end
  end

  test "algorithm pages retain order, freshness and missing terminals", %{db: db} do
    assert {:ok, %{rows: [%{"community" => _, "levels" => _}], after: next, revision: rev}} =
             Algorithms.louvain(db, limit: 1)

    Glider.run!(db, "CREATE (:Agent)")
    assert {:ok, %{fresh: :stale, revision: ^rev}} = Algorithms.louvain(db, after: next)
    assert {:ok, %{rows: [%{"modularity" => _} | _]}} = Algorithms.louvain(db, summary: true)

    assert {:ok, %{rows: [%{"mass" => mass, "score" => _, "hops" => _} | _]}} =
             Algorithms.ppr(db, [[1, 2.0]], types: ["NEEDS"])

    assert mass > 0
    assert {:error, _} = Algorithms.ppr(db, [999])
    assert {:ok, %{rows: rows}} = Algorithms.steiner(db, [1, 2, 3, 999])
    assert Enum.map(rows, & &1["kind"]) == ~w(node node edge unreached missing)
  end
end
