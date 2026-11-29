defmodule Glider.ReviewX2Pass4Test do
  # The fourth review of X2: an error that says what happened, options that
  # would do nothing, and the transaction route's known limit.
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

  # ------------------- 1: the transaction route's cliff, a known limit

  # Documents a known limit of the handle, stated in Glider.Moved,
  # Glider.Check.stream/2 and the README: once about as many other
  # processes use the handle as there are dirty CPU schedulers, a
  # transaction stalls for as long as they keep calling, each waiting call
  # timing out after 60 s. The slice that removes the limit turns this test
  # around.
  @tag :known_limit
  @tag timeout: 900_000
  test "known limit: with that many retrying callers, the transaction route stalls past one timeout" do
    {:ok, db} = Glider.open()
    :ok = Structure.install(db)
    for i <- 1..500, do: Glider.run!(db, "CREATE (:A {i: $i})-[:H]->(:B {i: $i})", i: i)
    test = self()
    others = :erlang.system_info(:dirty_cpu_schedulers) + 2
    # each reader retries after a failure, up to this many, so the test ends
    retries = 2

    readers =
      for _ <- 1..others do
        spawn(fn ->
          Enum.reduce_while(Stream.cycle([:read]), 0, fn _, failed ->
            try do
              Glider.all(db, "MATCH (n:A) RETURN count(n)")
              {:cont, failed}
            rescue
              e in Glider.Error ->
                send(test, {:failed, e.message})
                if failed + 1 < retries, do: {:cont, failed + 1}, else: {:halt, :done}
            end
          end)
        end)
      end

    Process.sleep(200)

    {us, r} =
      :timer.tc(fn ->
        Glider.transaction(db, fn ->
          {:ok, answer} = Structure.stream(db, :colors, depth: 1, limit: 100)
          length(Enum.to_list(answer))
        end)
      end)

    Enum.each(readers, &Process.exit(&1, :kill))

    # the answer is right, but the stall outlasted one 60 s timeout because
    # the callers came back, and their calls timed out
    assert {:ok, 1000} = r
    assert us > 90_000_000, "#{div(us, 1000)} ms: the limit may be gone; turn this test around"

    failures =
      Stream.repeatedly(fn ->
        receive do
          {:failed, m} -> m
        after
          0 -> nil
        end
      end)
      |> Enum.take_while(& &1)

    assert length(failures) > others
    assert Enum.all?(failures, &(&1 == "timed out waiting for another process's transaction"))
  end
end
