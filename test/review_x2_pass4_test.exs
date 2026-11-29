defmodule Glider.ReviewX2Pass4Test do
  # The fourth review of X2: an error that says what happened, options that
  # would do nothing, and the transaction route (once a known limit).
  use ExUnit.Case, async: false

  alias Glider.Structure
  alias Glider.Structure.{Slice, StaleRecord}

  @elements Enum.map_join(1..3, ", ", &"(s)-[:HAS]->(:E {name: 'same', k: #{&1}})")

  defp instances_db do
    {:ok, db} = Glider.open()
    :ok = Structure.install(db)
    for i <- 1..30, do: Glider.run!(db, "CREATE (s:S {code: $c}), " <> @elements, c: "S#{i}")
    {:ok, _} = Structure.plan(db, types: ["HAS"], store: "d")
    {:ok, %{rows: [t | _]}} = Structure.templates(db, dictionary: "d")
    {db, [dictionary: "d", instances: t["template"]]}
  end

  # ------------------------------ 2: stale before it began is not "moved"

  test "a dictionary stale before the stream began: StaleRecord, distinct from Moved, with the ways out" do
    {db, opts} = instances_db()
    {:ok, %{rows: all}} = Structure.templates(db, opts)
    # the review's F1: one unrelated write before, none during
    Glider.run!(db, "CREATE (:Unrelated)")

    assert {:error, %StaleRecord{kept: kept, revision: rev} = e} =
             Structure.stream(db, :templates, opts ++ [limit: 5])

    assert is_binary(kept) and is_integer(rev)
    message = Exception.message(e)
    assert message =~ "is not fresh"
    refute message =~ "moved"
    assert message =~ "Keep the record again"

    # by hand: the same, as data
    {:ok, first} = Structure.templates(db, opts ++ [limit: 5])
    assert first.fresh == :stale

    assert {:error, %StaleRecord{}} =
             Structure.templates(db, opts ++ [limit: 5, after: first.after])

    # the ways out: one call that fits ...
    assert {:ok, %Slice{rows: ^all, complete: true, fresh: :stale}} =
             Structure.templates(db, opts)

    # ... a mixed answer by name ...
    {:ok, slices} = Structure.stream(db, :templates, opts ++ [limit: 5, partial: true])
    assert slices |> Enum.flat_map(& &1.rows) |> length() == 30

    # ... or keep the record again
    {:ok, _} = Structure.plan(db, types: ["HAS"], store: "d")
    {:ok, answer} = Structure.stream(db, :templates, opts ++ [limit: 5])
    assert answer.fresh == :fresh and length(Enum.to_list(answer)) == 30

    # a write during an answer that began fresh is Moved
    {:ok, answer} = Structure.stream(db, :templates, opts ++ [limit: 5])

    assert_raise Glider.Moved, fn ->
      answer
      |> Stream.with_index()
      |> Enum.each(fn {_, i} -> if i == 0, do: Glider.run!(db, "CREATE (:During)") end)
    end
  end

  test "a colouring read with identity: stale before the stream began is StaleRecord too" do
    {:ok, db} = Glider.open()
    :ok = Structure.install(db)
    for i <- 1..20, do: Glider.run!(db, "CREATE (:A {code: $c})", c: "A#{i}")
    {:ok, _} = Structure.colors(db, store: "c")
    Glider.run!(db, "CREATE (:Unrelated)")

    assert {:error, %StaleRecord{}} =
             Structure.stream(db, {:read, "c"}, identity: "code", limit: 5)

    # without identity: the kept rows alone, one keeping, whatever the graph
    assert {:ok, %Glider.Answer{fresh: :stale} = answer} =
             Structure.stream(db, {:read, "c"}, limit: 5)

    assert length(Enum.to_list(answer)) == 20
  end

  # ------------------------------ 3: options that would do nothing

  test "options that would do nothing in a combination are refused before anything is sent" do
    {db, opts} = instances_db()
    {:ok, _} = Structure.colors(db, store: "c")

    # the review's F3
    assert {:error, msg} = Structure.classes(db, colors: "c")
    assert msg =~ "colors: names a kept colouring only with by: :colors"
    assert {:error, ^msg} = Structure.stream(db, :classes, colors: "c")
    assert {:ok, %Slice{kept: k}} = Structure.classes(db, by: :colors, colors: "c")
    assert is_binary(k)

    refused = [
      fn -> Structure.classes(db, fresh: :require) end,
      fn -> Structure.classes(db, by: :colors, colors: "c", labels: ["S"]) end,
      fn -> Structure.classes(db, by: :colors, colors: "c", depth: 2) end,
      fn -> Structure.classes(db, by: :colors, keys: ["code"]) end,
      fn -> Structure.classes(db, depth: 2) end,
      fn -> Structure.templates(db, opts ++ [types: ["HAS"]]) end,
      fn -> Structure.templates(db, types: ["HAS"], fresh: :require) end,
      fn -> Structure.plan(db, dictionary: "d", nodes: [1], labels: ["S"]) end,
      fn -> Structure.plan(db, fresh: :require) end,
      fn ->
        Structure.expand(db, opts[:instances], dictionary: "d", root: 1, identity: "code")
      end,
      fn -> Structure.expand(db, "chain:1", dictionary: "d") end,
      fn -> Structure.stream(db, :templates, opts ++ [min_count: 3]) end
    ]

    for call <- refused do
      assert {:error, "Glider.Structure: " <> rest} = call.()
      assert rest =~ "does nothing"
    end
  end

  # ------------------- 1: the transaction route, no longer a cliff

  # This test documented a known limit of the handle (processes waiting for
  # a transaction held dirty schedulers, so with as many of them as there
  # are dirty CPU schedulers the transaction stalled for as long as they
  # kept calling). Waiting now holds no scheduler (Glider.Turn), and the
  # test is turned around: with that many retrying readers, and with ten
  # times as many, the transaction route answers as fast as alone, and no
  # reader times out.
  for factor <- [1, 10] do
    test "the transaction route with #{factor}x as many retrying readers as dirty CPU schedulers" do
      {:ok, db} = Glider.open()
      :ok = Structure.install(db)
      for i <- 1..500, do: Glider.run!(db, "CREATE (:A {i: $i})-[:H]->(:B {i: $i})", i: i)
      test = self()
      others = (:erlang.system_info(:dirty_cpu_schedulers) + 2) * unquote(factor)

      route = fn ->
        :timer.tc(fn ->
          Glider.transaction(db, fn ->
            {:ok, answer} = Structure.stream(db, :colors, depth: 1, limit: 100)
            length(Enum.to_list(answer))
          end)
        end)
      end

      {alone, {:ok, 1000}} = route.()

      readers =
        for _ <- 1..others do
          spawn(fn ->
            Stream.repeatedly(fn ->
              case Glider.query(db, "MATCH (n:A) RETURN count(n)") do
                {:ok, _} -> :ok
                {:error, e} -> send(test, {:failed, e})
              end
            end)
            |> Stream.run()
          end)
        end

      Process.sleep(200)
      {us, r} = route.()
      Enum.each(readers, &Process.exit(&1, :kill))

      IO.puts(
        "transaction route: alone #{div(alone, 1000)} ms, with #{others} retrying readers #{div(us, 1000)} ms"
      )

      assert {:ok, 1000} = r
      # it waits its turn behind the readers' calls in the line, then runs
      # as fast as alone; nowhere near a 60 s timeout
      assert us < 10_000_000
      refute_received {:failed, _}
    end
  end
end
