defmodule Glider.VectorTest do
  use ExUnit.Case, async: true

  setup do
    {:ok, db} = Glider.open()
    :ok = Glider.Changes.install(db)
    :ok = Glider.Vector.install(db)
    Glider.run!(db, ~s|CREATE (:Doc {name: "one", tenant: "a"})|)
    Glider.run!(db, ~s|CREATE (:Doc {name: "two", tenant: "b"})|)
    {:ok, _} = Glider.Vector.create(db, "text", dims: 2, labels: ["Doc"])
    %{db: db}
  end

  test "vectors, hashes, search and freshness are native results", %{db: db} do
    assert {:ok, _} =
             Glider.Vector.put(db, "text",
               ids: [1, 2],
               vectors: [[1.0, 0.0], [0.0, 1.0]],
               hashes: ["one", "two"]
             )

    assert {:ok, %{rows: [%{"id" => 1, "hash" => "one", "state" => "fresh"}]}} =
             Glider.Vector.get(db, "text", ids: [1])

    assert {:ok, %{rows: [%{"id" => 2, "hash" => "two"}]}} =
             Glider.Vector.hashes(db, "text", ids: [2])

    assert {:ok, %{rows: [%{"id" => 1, "score" => score} | _], kept: kept}} =
             Glider.Vector.search(db, "text", vector: [1.0, 0.0], top: 2)

    assert score > 0.99
    assert is_binary(kept)
    assert {:ok, %{"complete" => true}} = Glider.Vector.complete(db, "text")

    assert {:ok, %{fresh: :fresh}} =
             Glider.Vector.search(db, "text", vector: [1.0, 0.0], fresh: :require)

    Glider.run!(db, ~s|MATCH (n:Doc {name: "one"}) SET n.name = "changed"|)

    assert {:ok, %{rows: [%{"id" => 1, "state" => "stale"}]}} =
             Glider.Vector.stale(db, "text")

    assert {:error, %{reason: :stale, fresh: :stale}} =
             Glider.Vector.search(db, "text", vector: [1.0, 0.0], fresh: :require)

    assert {:ok, %{rows: [%{"id" => 1, "why" => _}]}} =
             Glider.Vector.confirm(db, "text", ids: [1], hashes: ["changed"])
  end

  test "spaces and source batches expose engine rows", %{db: db} do
    assert {:ok, %{rows: [%{"space" => "text", "dims" => 2, "kept" => kept}]}} =
             Glider.Vector.spaces(db)

    assert is_binary(kept)

    assert {:ok, _} =
             Glider.Vector.put(db, "text", ids: [1, 2], vectors: [[1.0, 0.0], [0.9, 0.1]])

    assert {:ok, %{rows: [%{"id" => 2, "score" => _}]}} =
             Glider.Vector.similar(db, "text", id: 1)

    assert {:ok, _} = Glider.Vector.delete(db, "text", ids: [1])

    assert {:ok, %{rows: [%{"id" => 1, "state" => nil}]}} =
             Glider.Vector.get(db, "text", ids: [1])
  end

  test "indexed probes admit only live filtered nodes and can return hashes", %{db: db} do
    Glider.run!(
      db,
      ~s|CREATE (:Doc:Visible {name: "visible", ws: "w1", visibility: "person", owner: "u1"})|
    )

    Glider.run!(
      db,
      ~s|CREATE (:Doc:Hidden {name: "hidden", ws: "w2", visibility: "person", owner: "u2"})|
    )

    assert {:ok, _} =
             Glider.Vector.put(db, "text",
               ids: [3, 4],
               vectors: [[1.0, 0.0], [1.0, 0.0]],
               hashes: ["visible-hash", "hidden-hash"]
             )

    assert {:error, message} =
             Glider.Vector.search(db, "text", vector: [1.0, 0.0], probes: 8)

    assert message =~ "index"
    assert {:ok, _} = Glider.Vector.index(db, "text")

    filters = [
      scope_labels: ["Visible"],
      required_label: "Doc",
      scope_workspaces: ["w1"],
      scope_no_workspace: false,
      scope_owners: ["u1"],
      include_hash: true
    ]

    assert {:ok, %{rows: [%{"id" => 3, "hash" => "visible-hash"}]}} =
             Glider.Vector.search(db, "text", [vector: [1.0, 0.0], top: 10] ++ filters)

    assert {:ok, %{rows: [%{"id" => 3, "hash" => "visible-hash"}], message: message}} =
             Glider.Vector.search(db, "text", [vector: [1.0, 0.0], top: 10, probes: 8] ++ filters)

    assert message =~ "approximate"

    assert {:ok, %{message: similar_message}} =
             Glider.Vector.similar(db, "text", id: 4, probes: 8)

    assert similar_message =~ "approximate"
  end
end
