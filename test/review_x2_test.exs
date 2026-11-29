defmodule Glider.ReviewX2Test do
  # The review of X2: each finding's test (several the reviewer's own),
  # turned to assert the fixed behaviour.
  use ExUnit.Case, async: false

  defp ok!({:ok, answer}), do: answer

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

  defp colouring(n) do
    {:ok, db} = Glider.open()
    :ok = Structure.install(db)
    for i <- 1..n, do: Glider.run!(db, "CREATE (:A {i: $i})", i: i)
    {:ok, _} = Structure.colors(db, depth: 1, store: "c")
    db
  end

  # A stream whose `n`th element, when reached, runs `between` once.
  defp interrupted(stream, n, between) do
    Stream.transform(stream, 0, fn x, i ->
      if i == n, do: between.()
      {[x], i + 1}
    end)
  end

  test "a stream of a kept colouring kept again between slices raises Replaced" do
    db = colouring(20)

    rekeep = fn ->
      Glider.run!(db, "MATCH (n:A) CREATE (n)-[:X]->(:B)")
      {:ok, _} = Structure.colors(db, depth: 1, store: "c")
    end

    # the review's N2, and the other ways a caller would write it
    consume = [
      comprehension: fn s -> for %{"id" => id} <- s, do: id end,
      to_list: &Enum.to_list/1,
      flat_map: fn s -> Enum.flat_map(s, &[&1]) end,
      reduce: fn s -> Enum.reduce(s, 0, fn _, n -> n + 1 end) end,
      take_while: fn s -> s |> Stream.take_while(fn _ -> true end) |> Enum.to_list() end
    ]

    for {how, f} <- consume do
      {:ok, _} = Structure.colors(db, depth: 1, store: "c")
      stream = db |> Structure.stream({:read, "c"}, limit: 5) |> ok!() |> interrupted(5, rekeep)
      assert_raise Replaced, fn -> f.(stream) end
      _ = how
    end

    # partial: true gives the slices of the first keeping and the cut-off as data
    {:ok, _} = Structure.colors(db, depth: 1, store: "c")

    elements =
      db
      |> Structure.stream({:read, "c"}, limit: 5, partial: true)
      |> ok!()
      |> interrupted(1, rekeep)
      |> Enum.to_list()

    assert [%Slice{complete: false} = a, %Slice{complete: false} = b, %Replaced{}] = elements
    assert a.kept == b.kept

    # dropped between slices: the same
    {:ok, s} = Structure.read(db, "c", limit: 5)
    :ok = Structure.drop(db, "c")
    assert {:error, %Replaced{}} = Structure.read(db, "c", limit: 5, after: s.after)
  end

  test "a computed answer whose database moves between slices is refused, unless mixed is asked for" do
    db = colouring(20)
    late = fn -> Glider.run!(db, "CREATE (:Late)") end

    # one state: the whole answer
    assert length(Enum.to_list(ok!(Structure.stream(db, :colors, limit: 5)))) == 20

    # the review's N3: flattening a stream that moved
    for f <- [&Enum.to_list/1, fn s -> for r <- s, do: r end, &Enum.count/1] do
      stream = db |> Structure.stream(:colors, limit: 5) |> ok!() |> interrupted(5, late)
      assert_raise Glider.Moved, fn -> f.(stream) end
    end

    # by hand: the continuation is an error, unless mixed: true
    {:ok, first} = Structure.colors(db, limit: 5)
    late.()

    assert {:error, %Glider.Moved{procedure: "structure.colors"}} =
             Structure.colors(db, limit: 5, after: first.after)

    assert {:ok, %Slice{fresh: :stale}} =
             Structure.colors(db, limit: 5, after: first.after, mixed: true)

    # partial: true: every slice, each saying how it stands
    slices =
      db
      |> Structure.stream(:colors, limit: 5, partial: true)
      |> ok!()
      |> interrupted(0, late)
      |> Enum.to_list()

    assert [%Slice{fresh: :fresh} | rest] = slices
    assert List.last(rest).complete and Enum.all?(rest, &(&1.fresh == :stale))
  end

  test "check.run continued after the database moved is refused, unless mixed is asked for" do
    {:ok, db} = Glider.open()
    :ok = Glider.Check.install(db)
    for i <- 1..20, do: Glider.run!(db, "CREATE (:A {i: $i})", i: i)
    {:ok, first} = Glider.Check.run(db, limit: 3)
    Glider.run!(db, "CREATE (:Late)")
    assert {:error, %Glider.Moved{}} = Glider.Check.run(db, limit: 3, after: first.after)

    assert {:ok, %{fresh: :stale}} =
             Glider.Check.run(db, limit: 3, after: first.after, mixed: true)

    stream =
      db
      |> Glider.Check.stream(limit: 3)
      |> ok!()
      |> interrupted(1, fn -> Glider.run!(db, "CREATE (:L)") end)

    assert_raise Glider.Moved, fn -> Enum.flat_map(stream, & &1.findings) end
  end

  test "a kept record that turns stale during an answer goes on and says so" do
    db = colouring(20)
    {:ok, %Slice{fresh: :fresh} = first} = Structure.read(db, "c", limit: 5)
    Glider.run!(db, "CREATE (:Late)")

    assert {:ok, %Slice{fresh: :stale, kept: kept}} =
             Structure.read(db, "c", limit: 5, after: first.after)

    assert kept == first.kept

    # but not under fresh: :require
    {:ok, _} = Structure.colors(db, depth: 1, store: "c")
    {:ok, first} = Structure.read(db, "c", limit: 5, fresh: :require)
    Glider.run!(db, "CREATE (:Later)")

    assert {:error, %Glider.Structure.Stale{}} =
             Structure.read(db, "c", limit: 5, fresh: :require, after: first.after)
  end

  test "a change journal released between slices: every natural reading raises" do
    {:ok, db} = Glider.open()
    :ok = Glider.Changes.install(db)

    release = fn ->
      {:ok, now} = Glider.revision(db)
      {:ok, _} = Glider.Changes.release(db, now)
    end

    consume = [
      # the review's N1
      comprehension: fn s -> for %Glider.Changes.Change{id: id} <- s, do: id end,
      to_list: &Enum.to_list/1,
      reduce: fn s -> Enum.reduce(s, [], &[&1 | &2]) end,
      take_while: fn s -> s |> Stream.take_while(fn _ -> true end) |> Enum.to_list() end
    ]

    for {how, f} <- consume do
      {:ok, from} = Glider.revision(db)
      for i <- 1..7, do: Glider.run!(db, "CREATE (:N {i: $i})", i: i)

      stream =
        db
        |> Glider.Changes.stream(from, kinds: [:node], limit: 2)
        |> ok!()
        |> interrupted(2, release)

      assert_raise Glider.Changes.Unanswerable, fn -> f.(stream) end
      _ = how
    end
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

    all =
      db
      |> Structure.stream({:expand, t["template"]}, root: roots, types: ["HAS"])
      |> ok!()
      |> Enum.to_list()

    assert length(all) == 25_000
    assert all |> Enum.map(& &1["root"]) |> Enum.uniq() |> Enum.sort() == Enum.sort(roots)
  end

  # --------------------------------------- 6: a stopped stream carries on

  test "a stream stopped by its budget is carried on from the last cursor it gave" do
    {:ok, db} = Glider.open()
    :ok = Structure.install(db)
    for i <- 1..200, do: Glider.run!(db, "CREATE (:A {i: $i})", i: i)
    {:ok, _} = Structure.colors(db, store: "c")
    whole = db |> Structure.stream({:read, "c"}, limit: 50) |> ok!() |> Enum.to_list()

    {:ok, first} = Structure.read(db, "c", limit: 50)

    assert {:error, "statement stopped: " <> _} =
             Structure.read(db, "c", limit: 50, after: first.after, max_steps: 3)

    # a stream call stopped at its first slice says so as the call's error
    assert {:error, "statement stopped: " <> _} =
             Structure.stream(db, {:read, "c"}, limit: 50, after: first.after, max_steps: 3)

    rest =
      db
      |> Structure.stream({:read, "c"}, limit: 50, after: first.after)
      |> ok!()
      |> Enum.to_list()

    assert first.rows ++ rest == whole
  end

  # ------------------------------ pass 2: every transaction/2 that will not commit

  test "a nested transaction whose part failed returns the error naming the first failure" do
    {:ok, db} = Glider.open()
    test = self()

    outer =
      Glider.transaction(db, fn ->
        inner =
          Glider.transaction(db, fn ->
            Glider.run(db, "CREATE (:I)")
            Glider.run(db, "BAD")
            :inner_done
          end)

        send(test, {:inner, inner})

        # a nested call after the failure says so too, whatever it does
        send(test, {:later, Glider.transaction(db, fn -> :nothing end)})
        :outer_done
      end)

    assert_received {:inner, {:error, "nothing will be committed: " <> inner}}
    assert inner =~ "unrecognised statement"
    assert_received {:later, {:error, "nothing will be committed: " <> _}}
    assert {:error, "nothing was committed: " <> outer_why} = outer
    assert outer_why =~ "unrecognised statement"

    # and one that succeeds is {:ok, _}
    assert {:ok, {:ok, {:ok, 1}}} =
             Glider.transaction(db, fn ->
               Glider.transaction(db, fn -> Glider.run(db, "CREATE (:Fine)") end)
             end)
  end

  # ------------------------- pass 2: one rule for what commits on its own

  @tag :tmp_dir
  test "checkpoint and COMPACT inside a transaction are refused before anything is sent",
       %{tmp_dir: dir} do
    {:ok, db} = Glider.open(Path.join(dir, "c.gldb"))

    assert {:ok, :done} =
             Glider.transaction(db, fn ->
               Glider.run!(db, "CREATE (:Mine)")

               for call <- [
                     fn -> Glider.checkpoint(db) end,
                     fn -> Glider.run(db, "COMPACT") end,
                     fn -> Glider.query(db, "  compact ;", %{}, max_rows: 10) end
                   ] do
                 assert {:error, reason} = call.()
                 assert reason =~ "commits on its own"
                 assert reason =~ "run it before the transaction begins or after it returns"
               end

               :done
             end)

    assert {:ok, %{"nodes" => 1}} = Glider.stats(db)
    assert :ok = Glider.checkpoint(db)
    assert {:ok, _} = Glider.run(db, "COMPACT")
  end
end
