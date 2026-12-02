defmodule Glider.ContextTest do
  use ExUnit.Case, async: true

  setup do
    {:ok, db} = Glider.open()

    Glider.run!(db, """
    CREATE (ada:Person {name: "Ada Lovelace", born: 1815, embedding: [0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8]})
    """)

    Glider.run!(db, ~s|CREATE (:Person {name: "Charles Babbage", born: 1791})|)
    Glider.run!(db, ~s|CREATE (:Machine {name: "Analytical Engine", status: "design"})|)
    Glider.run!(db, ~s|CREATE (:Machine {name: "Difference Engine", status: "built"})|)

    Glider.run!(db, """
    MATCH (a:Person), (b:Person) WHERE a.name = "Ada Lovelace" AND b.name = "Charles Babbage"
    CREATE (a)-[:KNEW {since: 1833}]->(b)
    """)

    Glider.run!(
      db,
      ~s|MATCH (p:Person), (m:Machine) WHERE p.name = "Charles Babbage" CREATE (p)-[:DESIGNED]->(m)|
    )

    %{db: db}
  end

  test "procedures need the extension installed", %{db: db} do
    assert {:error, msg} = Glider.Context.retrieve(db, seeds: [1])
    assert msg =~ "CREATE EXTENSION context"
    assert :ok = Glider.Context.install(db)
    assert :ok = Glider.Context.install(db)
    assert {:ok, exts} = Glider.extensions(db)
    assert %{name: "context", installed: "1.0"} = Enum.find(exts, &(&1.name == "context"))
  end

  test "retrieve returns compact text with refs to pass back", %{db: db} do
    :ok = Glider.Context.install(db)
    assert {:ok, ctx} = Glider.Context.retrieve(db, query: "Ada Lovelace", budget: 400)
    assert ctx.text =~ "# context:"
    assert ctx.text =~ ~s|n1:Person name="Ada Lovelace"|
    assert ctx.text =~ "embedding=<vector 8>"
    assert ctx.text =~ "n1 -KNEW{since=1833}-> n2"
    assert "n1" in ctx.refs and "n2" in ctx.refs
    assert ctx.tokens <= 400

    # Nodes already shown are linked to, not described again.
    assert {:ok, more} = Glider.Context.retrieve(db, seeds: ["n2"], seen: ctx.refs, budget: 400)
    refute more.text =~ ~s|n1:Person|
  end

  test "json and rows formats", %{db: db} do
    :ok = Glider.Context.install(db)

    assert {:ok, %{"nodes" => nodes, "edges" => _}} =
             Glider.Context.retrieve(db, seeds: [1], format: "json")

    assert Enum.any?(nodes, &(&1["id"] == 1))

    assert {:ok, [%{id: 1, ref: "n1", hops: 0} | _]} =
             Glider.Context.retrieve(db, seeds: [1], format: :rows)
  end

  test "search, through a scan and through the index", %{db: db} do
    :ok = Glider.Context.install(db)

    assert {:ok, [%{id: 3, ref: "n3", name: "Analytical Engine"} | _]} =
             Glider.Context.search(db, "analytical")

    assert {:ok, msg} = Glider.Context.index(db)
    assert msg =~ "indexed 4 nodes"
    assert {:ok, [%{id: 3} | _]} = Glider.Context.search(db, "analytical")
    # Writes keep the index current, including inside transactions.
    {:ok, _} =
      Glider.transaction(db, fn ->
        Glider.run!(db, ~s|CREATE (:Machine {name: "Jacquard Loom"})|)
      end)

    assert {:ok, [%{name: "Jacquard Loom"}]} = Glider.Context.search(db, "jacquard")
    assert :ok = Glider.Context.unindex(db)
  end

  test "paths and schema", %{db: db} do
    :ok = Glider.Context.install(db)
    assert {:ok, p} = Glider.Context.paths(db, "n1", 4)
    assert p.text =~ "n1 -KNEW{since=1833}-> n2 -DESIGNED-> n4"
    assert {:ok, card} = Glider.Context.schema(db)
    assert card =~ "(:Person)-[:KNEW {since:int}]->(:Person)"
  end

  test "functions in queries, and the query builder", %{db: db} do
    :ok = Glider.Context.install(db)

    assert [[~s|n2:Person name="Charles Babbage" born=1791|]] =
             Glider.all(db, ~s|MATCH (p:Person) WHERE p.born < 1800 RETURN context.card(p)|)

    assert {:ok, n} = Glider.Context.tokens(db, "hello world")
    assert n in 2..4

    import Glider.Query
    assert {:ok, r} = call(:"context.search", query: "babbage") |> Glider.query(db)
    assert [[2, "n2" | _]] = r.rows
  end

  test "bad arguments are refused before they reach the engine", %{db: db} do
    :ok = Glider.Context.install(db)
    assert {:error, msg} = Glider.Context.retrieve(db, seeds: [1], nonsense: 1)
    assert msg =~ "no argument :nonsense"
    assert {:error, _} = Glider.create_extension(db, "x; CLEAR")
  end

  test "scoped retrieval exposes structured answer and vector seed provenance", %{db: db} do
    :ok = Glider.Context.install(db)
    :ok = Glider.Changes.install(db)
    :ok = Glider.Vector.install(db)
    {:ok, _} = Glider.Vector.create(db, "text", dims: 2, labels: ["Person"])

    {:ok, _} =
      Glider.Vector.put(db, "text", ids: [1, 2], vectors: [[1.0, 0.0], [0.9, 0.1]])

    assert {:ok, _} = Glider.Vector.index(db, "text")

    assert {:ok, answer} =
             Glider.Context.retrieve(db,
               seeds: [1],
               scope_labels: ["Person"],
               weights: [2],
               vector_space: "text",
               vector: [1.0, 0.0],
               vector_probes: 8,
               budget: 300
             )

    assert answer.result.text =~ "Ada Lovelace"
    refute answer.result.text =~ "Analytical Engine"
    assert answer.revision == nil
    assert answer.space_revision == nil
    assert is_list(answer.seeds)
    assert is_map(answer.left_out)
    assert answer.space == "text"
    assert answer.fresh in [:fresh, :stale, :unknown]
    assert is_binary(answer.kept)

    # Hidden writes must not disclose the database's revision in the scoped
    # answer, including its end row and the application-facing wrapper.
    Glider.run!(db, ~s|MATCH (n:Machine {name: "Analytical Engine"}) SET n.status = "planned"|)

    assert {:ok, after_hidden_write} =
             Glider.Context.retrieve(db,
               seeds: [1],
               scope_labels: ["Person"],
               weights: [2],
               vector_space: "text",
               vector: [1.0, 0.0],
               vector_probes: 8,
               budget: 300
             )

    assert after_hidden_write.result.text == answer.result.text
    assert after_hidden_write.message == answer.message
    assert after_hidden_write.revision == nil
    assert after_hidden_write.space_revision == nil

    assert {:ok, scoped_rows} =
             Glider.Context.retrieve(db,
               seeds: [1],
               scope_labels: ["Person"],
               format: "rows"
             )

    assert scoped_rows.revision == nil
    assert Enum.all?(scoped_rows.result, &is_nil(&1["revision"]))

    assert {:ok, %{revision: revision}} =
             Glider.Context.retrieve_data(db,
               seeds: [1],
               scope_labels: ["Person"],
               database_facts: true
             )

    assert is_integer(revision)

    assert {:ok, %{result: %{"nodes" => [_ | _]}}} =
             Glider.Context.retrieve_data(db, seeds: [1], format: "json")

    assert {:ok, %{result: [%{"ref" => "n1"} | _]}} =
             Glider.Context.retrieve_data(db, seeds: [1], format: "rows")

    Glider.run!(db, ~s|MATCH (n:Person {name: "Ada Lovelace"}) SET n.born = 1816|)

    assert {:error, %{reason: :stale, kept: _, revision: nil}} =
             Glider.Context.retrieve(db,
               vector_space: "text",
               vector: [1.0, 0.0],
               fresh: :require
             )
  end
end
