defmodule Glider.ReviewX2Test do
  # The review of X2: each finding's test (several the reviewer's own),
  # turned to assert the fixed behaviour.
  use ExUnit.Case, async: false

  alias Glider.Structure
  alias Glider.Structure.{Compact, Replaced, Slice}

  @moduletag timeout: 120_000

  defp run_many(n, fun) do
    t0 = System.monotonic_time(:millisecond)
    results = 1..n |> Enum.map(fn _ -> Task.async(fun) end) |> Task.await_many(:infinity)
    {System.monotonic_time(:millisecond) - t0, results}
  end

  # ------------------------------------------ 1: a read opens no transaction

  test "thirty concurrent reads of a kept colouring and a dictionary finish at once" do
    {:ok, db} = Glider.open()
    :ok = Structure.install(db)
    for _ <- 1..20, do: Glider.run!(db, "CREATE (:S)-[:H]->(:E {n: 'a long constant text'})")
    {:ok, _} = Structure.colors(db, depth: 1, store: "c")
    {:ok, _} = Structure.plan(db, types: ["H"], store: "p")
    ids = Glider.all(db, "MATCH (n) RETURN id(n) LIMIT 4") |> List.flatten()

    {ms, results} =
      run_many(30, fn ->
        with {:ok, %Slice{}} <- Structure.read(db, "c"),
             {:ok, %Slice{}} <- Structure.classes(db, by: :colors, colors: "c"),
             {:ok, %Compact{}} <- Structure.compact(db, ids, "p"),
             {:ok, %{text: _}} <- Structure.dictionary_text(db, "p"),
             do: :ok
      end)

    assert Enum.reject(results, &(&1 == :ok)) == []
    # before the fix: 120 s and twenty failures for the read alone
    assert ms < 5_000, "#{ms} ms"
  end

  test "a read of a kept record is one statement" do
    {:ok, db} = Glider.open()
    :ok = Structure.install(db)
    {:ok, _} = Structure.colors(db, store: "c")
    {:ok, _} = Structure.plan(db, store: "p")
    id = make_ref()
    test = self()

    :telemetry.attach(
      id,
      [:glider, :query, :stop],
      fn _, _, %{db: ^db} = m, _ ->
        send(test, {:statement, m.query})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(id) end)

    for call <- [
          fn -> Structure.read(db, "c") end,
          fn -> Structure.compact(db, [], "p") end,
          fn -> Structure.dictionary_text(db, "p") end,
          fn -> Structure.read(db, "c", fresh: :require) end
        ] do
      {:ok, _} = call.()
      assert_receive {:statement, "CALL structure." <> _}
      refute_receive {:statement, _}, 50
    end
  end

  # ----------------------------- 2: a stream never mixes keepings or states

  test "a stream of a kept colouring kept again between slices ends with Replaced" do
    {:ok, db} = Glider.open()
    :ok = Structure.install(db)
    for i <- 1..20, do: Glider.run!(db, "CREATE (:A {i: $i})", i: i)
    {:ok, _} = Structure.colors(db, depth: 1, store: "c")

    elements =
      db
      |> Structure.stream({:read, "c"}, limit: 5)
      |> Stream.with_index()
      |> Enum.map(fn {element, i} ->
        if i == 1 do
          Glider.run!(db, "MATCH (n:A) CREATE (n)-[:X]->(:B)")
          {:ok, _} = Structure.colors(db, depth: 1, store: "c")
        end

        element
      end)

    assert [%Slice{complete: false} = a, %Slice{complete: false} = b, %Replaced{}] = elements
    # every row handed out is of the one keeping the stream began with
    assert a.kept == b.kept
    assert (a.rows ++ b.rows) |> Enum.map(& &1["color"]) |> Enum.uniq() |> length() == 1

    # dropped between slices: the same
    {:ok, s} = Structure.read(db, "c", limit: 5)
    :ok = Structure.drop(db, "c")
    assert {:error, %Replaced{}} = Structure.read(db, "c", limit: 5, after: s.after)
  end

  test "a stream of colours computed in the call says when the database moved during it" do
    {:ok, db} = Glider.open()
    :ok = Structure.install(db)
    for i <- 1..20, do: Glider.run!(db, "CREATE (:A {i: $i})", i: i)

    still = db |> Structure.stream(:colors, limit: 5) |> Enum.to_list()
    assert Enum.all?(still, &(&1.fresh == :fresh))

    moved =
      db
      |> Structure.stream(:colors, limit: 5)
      |> Stream.with_index()
      |> Enum.map(fn {s, i} ->
        if i == 0, do: Glider.run!(db, "CREATE (:Late)")
        s
      end)

    assert [%Slice{fresh: :fresh} | rest] = moved
    last = List.last(rest)
    assert last.complete and last.fresh == :stale
    assert Enum.all?(rest, &(&1.fresh == :stale))
  end

  test "a kept record that turns stale during an answer goes on and says so" do
    {:ok, db} = Glider.open()
    :ok = Structure.install(db)
    for i <- 1..20, do: Glider.run!(db, "CREATE (:A {i: $i})", i: i)
    {:ok, _} = Structure.colors(db, depth: 1, store: "c")
    {:ok, %Slice{fresh: :fresh} = first} = Structure.read(db, "c", limit: 5)
    Glider.run!(db, "CREATE (:Late)")

    assert {:ok, %Slice{fresh: :stale, kept: kept}} =
             Structure.read(db, "c", limit: 5, after: first.after)

    assert kept == first.kept
  end

  # ---------------------------------------------- 5: expand in pieces

  test "expand of a thousand instances comes in slices and as a stream" do
    {:ok, db} = Glider.open()
    :ok = Structure.install(db)
    elements = Enum.map_join(1..12, ", ", &"(s)-[:HAS]->(:Element {name: 'same', k: #{&1}})")

    for i <- 1..1000 do
      Glider.run!(db, "CREATE (s:Station {code: $c}), " <> elements, c: "S#{i}")
    end

    {:ok, %{rows: [t | _]}} = Structure.templates(db, types: ["HAS"])

    {:ok, %{rows: inst}} =
      Structure.templates(db, types: ["HAS"], instances: t["template"], limit: 1000)

    roots = Enum.map(inst, & &1["root"])
    assert length(roots) == 1000

    # one call: a slice of whole instances, not a failure
    assert {:ok, %Slice{complete: false, after: cursor, rows: rows}} =
             Structure.expand(db, t["template"], root: roots, types: ["HAS"])

    assert is_binary(cursor) and rem(length(rows), 25) == 0

    slices =
      db
      |> Structure.stream({:expand, t["template"]}, root: roots, types: ["HAS"])
      |> Enum.to_list()

    all = Enum.flat_map(slices, & &1.rows)
    assert length(all) == 25_000
    assert List.last(slices).complete and length(slices) > 1
    assert all |> Enum.map(& &1["root"]) |> Enum.uniq() |> Enum.sort() == Enum.sort(roots)
  end

  # --------------------------------------- 6: a stopped stream carries on

  test "a stream stopped by its budget is carried on from the last cursor it gave" do
    {:ok, db} = Glider.open()
    :ok = Structure.install(db)
    for i <- 1..200, do: Glider.run!(db, "CREATE (:A {i: $i})", i: i)
    {:ok, _} = Structure.colors(db, store: "c")
    whole = db |> Structure.stream({:read, "c"}, limit: 50) |> Enum.flat_map(& &1.rows)

    {:ok, first} = Structure.read(db, "c", limit: 50)

    assert {:error, "statement stopped: " <> _} =
             Structure.read(db, "c", limit: 50, after: first.after, max_steps: 3)

    assert_raise Glider.Error, ~r/statement stopped/, fn ->
      db
      |> Structure.stream({:read, "c"}, limit: 50, after: first.after, max_steps: 3)
      |> Enum.to_list()
    end

    rest =
      db
      |> Structure.stream({:read, "c"}, limit: 50, after: first.after)
      |> Enum.flat_map(& &1.rows)

    assert first.rows ++ rest == whole
  end
end
