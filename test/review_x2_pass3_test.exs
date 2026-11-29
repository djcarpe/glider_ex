defmodule Glider.ReviewX2Pass3Test do
  # The third review of X2: answers that read the graph as well as a kept
  # record, freshness handed to a stream's caller, and a busy database.
  use ExUnit.Case, async: false

  alias Glider.Structure
  alias Glider.Structure.Slice

  @moduletag timeout: 120_000

  @elements Enum.map_join(1..3, ", ", &"(s)-[:HAS]->(:E {name: 'same', k: #{&1}})")

  defp instances_db do
    {:ok, db} = Glider.open()
    :ok = Structure.install(db)
    for i <- 1..30, do: Glider.run!(db, "CREATE (s:S {code: $c}), " <> @elements, c: "S#{i}")
    {:ok, _} = Structure.plan(db, types: ["HAS"], store: "d")
    {:ok, %{rows: [t | _]}} = Structure.templates(db, dictionary: "d")
    {db, [dictionary: "d", instances: t["template"]]}
  end

  defp interrupted(stream, n, between) do
    Stream.transform(stream, 0, fn x, i ->
      if i == n, do: between.()
      {[x], i + 1}
    end)
  end

  defp roots(rows), do: rows |> Enum.map(& &1["root"]) |> Enum.sort()

  # ------------------------------------- 1: kept record and the graph now

  @writes [
    change_anchor: "MATCH (s:S)-[:HAS]->(e:E {k: 1}) WHERE s.code IN ['S5'] SET e.name = 'other'",
    delete_anchor: "MATCH (s:S {code: 'S5'}) DETACH DELETE s",
    change_passed:
      "MATCH (s:S)-[:HAS]->(e:E {k: 1}) WHERE s.code IN ['S1','S2'] SET e.name = 'other'",
    change_later: "MATCH (s:S)-[:HAS]->(e:E {k: 1}) WHERE s.code IN ['S28'] SET e.name = 'other'",
    add_instance: "CREATE (s:S {code: 'S99'}), " <> @elements,
    unrelated: "CREATE (:Z)"
  ]

  test "a stream of a kept dictionary's instances is one state or raises Moved, whatever the write" do
    for {name, write} <- @writes do
      {db, opts} = instances_db()
      {:ok, %{rows: before}} = Structure.templates(db, opts)
      {:ok, answer} = Structure.stream(db, :templates, opts ++ [limit: 5])
      assert answer.kept != nil and answer.fresh == :fresh
      stream = interrupted(answer, 5, fn -> Glider.run!(db, write) end)

      e = assert_raise Glider.Moved, fn -> Enum.to_list(stream) end
      _ = name
      assert Exception.message(e) =~ "keep the answer"

      # the dictionary is now stale: a stream of it is refused before any row
      assert {:error, %Glider.Structure.StaleRecord{}} =
               Structure.stream(db, :templates, opts ++ [limit: 5])

      # without a write, the whole answer
      {db, opts} = instances_db()
      {:ok, answer} = Structure.stream(db, :templates, opts ++ [limit: 5])
      assert roots(Enum.to_list(answer)) == roots(before)
    end
  end

  test "continued by hand after a write, the instances are Moved, mixed or not" do
    {db, opts} = instances_db()
    {:ok, first} = Structure.templates(db, opts ++ [limit: 5])
    Glider.run!(db, "MATCH (s:S {code: 'S5'}) DETACH DELETE s")

    # the engine itself refuses the continuation (reason moved): its place in
    # a list worked out at each call cannot be found again in another graph
    assert {:error, %Glider.Moved{procedure: "structure.templates"}} =
             Structure.templates(db, opts ++ [limit: 5, after: first.after])

    # so mixed: true cannot give a mixed slice of it either
    assert {:error, %Glider.Moved{}} =
             Structure.templates(db, opts ++ [limit: 5, after: first.after, mixed: true])

    # and a partial stream ends with it as data
    {:ok, answer} = Structure.stream(db, :templates, opts ++ [limit: 5, partial: true])
    Glider.run!(db, "MATCH (s:S {code: 'S6'}) DETACH DELETE s")
    assert [%Slice{complete: false}, %Glider.Moved{}] = Enum.to_list(answer)
  end

  test "the engine's moved, for real, on every list worked out at each call" do
    {:ok, db} = Glider.open()
    :ok = Structure.install(db)

    for i <- 1..12 do
      Glider.run!(db, "CREATE (s:S {k: $k})-[:H]->(:E {k: $k}), (s)-[:H]->(:F)", k: rem(i, 4))
    end

    {:ok, %Slice{rows: [%{"template" => t}]}} = Structure.templates(db, types: ["H"])

    lists = [
      classes: fn o -> Structure.classes(db, [labels: ["S"], keys: ["k"], min_size: 1] ++ o) end,
      instances: fn o -> Structure.templates(db, [types: ["H"], instances: t] ++ o) end,
      paths: fn o -> Structure.paths(db, [types: ["H"]] ++ o) end
    ]

    for {name, call} <- lists do
      {:ok, %Slice{complete: false, after: cursor}} = call.(limit: 1)
      Glider.run!(db, "CREATE (:S {k: 9})-[:H]->(:E {k: 9})")
      assert {:error, %Glider.Moved{}} = call.(limit: 1, after: cursor), "#{name}"
      assert {:error, %Glider.Moved{}} = call.(limit: 1, after: cursor, mixed: true), "#{name}"
    end

    # a list keyed by node id goes on across a change, and mixed: gives it
    {:ok, %Slice{after: cursor}} = Structure.colors(db, limit: 3)
    Glider.run!(db, "CREATE (:Late)")
    assert {:error, %Glider.Moved{}} = Structure.colors(db, limit: 3, after: cursor)

    assert {:ok, %Slice{fresh: :stale}} =
             Structure.colors(db, limit: 3, after: cursor, mixed: true)
  end

  test "a kept colouring read with identity: reads the graph too" do
    {:ok, db} = Glider.open()
    :ok = Structure.install(db)
    for i <- 1..20, do: Glider.run!(db, "CREATE (:A {code: $c})", c: "A#{i}")
    {:ok, _} = Structure.colors(db, store: "c")
    {:ok, first} = Structure.read(db, "c", identity: "code", limit: 5)
    Glider.run!(db, "MATCH (a:A {code: 'A9'}) SET a.code = 'renamed'")

    assert {:error, %Glider.Structure.StaleRecord{}} =
             Structure.read(db, "c", identity: "code", limit: 5, after: first.after)

    # without identity: the kept rows alone, one keeping, and it says stale
    {:ok, first} = Structure.read(db, "c", limit: 5)
    Glider.run!(db, "CREATE (:Late)")
    assert {:ok, %Slice{fresh: :stale}} = Structure.read(db, "c", limit: 5, after: first.after)
  end

  # ---------------------- 2: a stream's caller is handed what it reads

  test "a stale kept record is never streamed without the call saying it is stale" do
    {db, opts} = instances_db()
    {:ok, _} = Structure.colors(db, store: "c")
    Glider.run!(db, "CREATE (:Z)")
    {:ok, [%{kept: dict}]} = Structure.dictionaries(db)
    {:ok, [%{kept: colouring}]} = Structure.stored(db)
    [[root]] = Glider.all(db, "MATCH (s:S {code: 'S1'}) RETURN id(s)")

    for {procedure, o, kept} <- [
          {{:read, "c"}, [], colouring},
          {:classes, [by: :colors, colors: "c"], colouring},
          {:templates, opts, dict},
          {{:expand, opts[:instances]}, [dictionary: "d", root: root], dict}
        ] do
      assert {:ok, %Glider.Answer{kept: ^kept, fresh: :stale, revision: rev}} =
               Structure.stream(db, procedure, o)

      assert is_integer(rev)

      # and under fresh: :require it is refused before any row
      assert {:error, %Glider.Structure.Stale{kept: ^kept}} =
               Structure.stream(db, procedure, o ++ [fresh: :require])
    end

    # an answer computed from the graph says the revision it is about
    {:ok, rev} = Glider.revision(db)

    assert {:ok, %Glider.Answer{kept: nil, fresh: :fresh, revision: ^rev}} =
             Structure.stream(db, :colors)
  end

  # ---------------------------------------------- 3: a busy database

  defp busy(db) do
    parent = self()

    writer =
      spawn_link(fn ->
        send(parent, :writing)

        Stream.repeatedly(fn ->
          Glider.run!(db, "CREATE (:Z)")
          Process.sleep(1)
        end)
        |> Stream.run()
      end)

    assert_receive :writing
    on_exit(fn -> Process.exit(writer, :kill) end)
    writer
  end

  defp quiet(writer) do
    ref = Process.monitor(writer)
    Process.unlink(writer)
    Process.exit(writer, :kill)
    assert_receive {:DOWN, ^ref, :process, ^writer, _}
  end

  test "on a busy database: the default raises Moved, and each documented route gives an answer" do
    {:ok, db} = Glider.open()
    :ok = Structure.install(db)
    for i <- 1..200, do: Glider.run!(db, "CREATE (:A {i: $i})", i: i)
    writer = busy(db)

    # the default: one state or a failure; on this database, the failure
    moved =
      Enum.find_value(1..20, fn _ ->
        try do
          {:ok, answer} = Structure.stream(db, :colors, labels: ["A"], limit: 5)
          200 = length(Enum.to_list(answer))
          nil
        rescue
          e in Glider.Moved -> e
        end
      end)

    assert %Glider.Moved{} = e = moved

    assert Exception.message(e) =~ "keep the answer (store:) and read the kept record"
    assert Exception.message(e) =~ "inside Glider.transaction/2"
    assert Exception.message(e) =~ "mixed: true"

    # 1. keep it, then read the kept record: one keeping, however the graph moves
    {:ok, _} = Structure.colors(db, labels: ["A"], store: "a")
    {:ok, answer} = Structure.stream(db, {:read, "a"}, limit: 50)
    assert length(Enum.to_list(answer)) == 200
    assert answer.fresh in [:fresh, :stale]

    # 2. inside a transaction: the writer waits, the answer is one state
    {:ok, rows} =
      Glider.transaction(db, fn ->
        {:ok, answer} = Structure.stream(db, :colors, labels: ["A"], limit: 50)
        Enum.to_list(answer)
      end)

    assert length(rows) == 200

    # 3. a mixed answer, by name
    {:ok, slices} = Structure.stream(db, :colors, labels: ["A"], limit: 5, partial: true)
    slices = Enum.to_list(slices)
    assert slices |> Enum.flat_map(& &1.rows) |> length() == 200
    assert Enum.all?(slices, &(&1.fresh in [:fresh, :stale]))

    # check.run: the transaction route
    :ok = Glider.Check.install(db)

    {:ok, reports} =
      Glider.transaction(db, fn ->
        {:ok, run} = Glider.Check.stream(db, limit: 100)
        Enum.to_list(run)
      end)

    assert List.last(reports).complete
    quiet(writer)
  end

  test "what counts as moved" do
    {:ok, db} = Glider.open()
    :ok = Structure.install(db)
    for i <- 1..20, do: Glider.run!(db, "CREATE (:A {i: $i})", i: i)
    {:ok, _} = Structure.colors(db, store: "other")

    between = [
      nothing_changed: {fn -> Glider.run!(db, "MATCH (a:A {i: 1}) SET a.i = 1") end, :fresh},
      a_read: {fn -> Glider.all(db, "MATCH (a) RETURN count(a)") end, :fresh},
      rolled_back:
        {fn ->
           Task.async(fn ->
             Glider.transaction(db, fn ->
               Glider.run!(db, "CREATE (:Gone)")
               Glider.rollback(db, :no)
             end)
           end)
           |> Task.await()
         end, :fresh},
      another_kept: {fn -> {:ok, _} = Structure.colors(db, depth: 1, store: "x") end, :moved},
      another_dropped: {fn -> :ok = Structure.drop(db, "other") end, :moved},
      unrelated_label: {fn -> Glider.run!(db, "CREATE (:Unrelated)") end, :moved}
    ]

    for {name, {write, expected}} <- between do
      {:ok, first} = Structure.colors(db, labels: ["A"], limit: 5)
      write.()
      got = Structure.colors(db, labels: ["A"], limit: 5, after: first.after)

      case expected do
        :fresh -> assert {:ok, %Slice{fresh: :fresh}} = got, "#{name}"
        :moved -> assert {:error, %Glider.Moved{}} = got, "#{name}"
      end

      if name == :another_dropped, do: {:ok, _} = Structure.colors(db, store: "other")
    end
  end
end
