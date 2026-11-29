Code.require_file("support/handle_calls.ex", __DIR__)

defmodule Glider.TurnGivenBackTest do
  # Every call that is given a turn gives it back. For every public function
  # of the library that touches a handle, listed from the modules' exports
  # (so that a function added later fails the inventory until it is listed
  # here): called once, while the handle is taken, by a process that then
  # sits idle for as long as it lives, a second process's call proceeds at
  # once afterwards, whether the first call returned a value, returned an
  # error, raised, or was killed in the middle.
  use ExUnit.Case, async: false

  @moduletag timeout: 900_000
  @moduletag :tmp_dir

  import Glider.Test.HandleCalls

  test "every export is listed: as touching a handle (with a call) or as touching none" do
    listed = MapSet.new(Map.keys(calls()) ++ no_handle())
    missing = Enum.reject(exports(), &MapSet.member?(listed, &1))
    assert missing == [], "not listed here: #{inspect(missing)}"
  end

  # The handle is taken: by a statement running (`:running`), or by another
  # process's open transaction (`:transaction`), for about 300 ms.
  defp take(db, :running) do
    spawn(fn ->
      Glider.query(db, "MATCH (a:N), (b:N) WHERE a.i = b.i + 100000 RETURN count(*)", %{},
        max_millis: 300
      )
    end)
  end

  defp take(db, :transaction) do
    test = self()

    spawn(fn ->
      Glider.transaction(db, fn ->
        send(test, :taken)
        Process.sleep(300)
      end)
    end)

    receive do
      :taken -> :ok
    after
      10_000 -> flunk("could not take the handle")
    end
  end

  defp second_proceeds(db, what) do
    {us, r} =
      :timer.tc(fn -> Glider.query(db, "MATCH (n:Nope) RETURN count(n)", %{}, wait: 5_000) end)

    assert {:ok, _} = r, "#{what}: a second process's call did not proceed: #{inspect(r)}"
    assert us < 2_000_000, "#{what}: a second process's call took #{div(us, 1000)} ms"
  end

  defp idle_after(call, c) do
    test = self()

    spawn(fn ->
      r =
        try do
          {:returned, call.(c)}
        rescue
          e -> {:raised, e}
        catch
          kind, value -> {kind, value}
        end

      send(test, {:first, self(), r})
      # sits idle for as long as it lives
      receive do
        :never -> :ok
      end
    end)
  end

  test "a call given a turn gives it back, however it ends", %{tmp_dir: dir} do
    c = fixture(dir, 800)
    outcomes = %{returned: 0, raised: 0, other: 0}

    outcomes =
      for {{m, f, a}, call} <- Enum.sort(calls()),
          by <- [:running, :transaction],
          reduce: outcomes do
        acc ->
          what = "#{inspect(m)}.#{f}/#{a} behind a #{by}"
          take(c.db, by)
          Process.sleep(20)
          first = idle_after(call, c)
          assert_receive {:first, ^first, r}, 30_000

          # the line is empty and a second process goes straight on
          second_proceeds(c.db, what)
          assert Glider.Native.waiting(c.db) == 0, what
          Process.exit(first, :kill)

          case r do
            {:returned, _} -> %{acc | returned: acc.returned + 1}
            {:raised, _} -> %{acc | raised: acc.raised + 1}
            _ -> %{acc | other: acc.other + 1}
          end
      end

    IO.puts("turns given back: #{inspect(outcomes)}")
    assert outcomes.raised > 0 and outcomes.returned > 0
  end

  test "a call killed in the middle gives its turn back", %{tmp_dir: dir} do
    c = fixture(dir, 800)

    for {{m, f, a}, call} <- Enum.sort(calls()), at <- [5, 40] do
      what = "#{inspect(m)}.#{f}/#{a} killed after #{at} ms"
      take(c.db, :running)
      Process.sleep(10)
      first = idle_after(call, c)
      Process.sleep(at)
      Process.exit(first, :kill)
      ref = Process.monitor(first)
      assert_receive {:DOWN, ^ref, :process, _, _}
      second_proceeds(c.db, what)
      assert Glider.Native.waiting(c.db) == 0, what
    end
  end

  test "a call that raises after it was given its turn and before it took it gives it back" do
    {:ok, db} = Glider.open()
    for i <- 1..800, do: Glider.run!(db, "CREATE (:N {i: $i})", i: i)
    take(db, :running)
    Process.sleep(20)
    test = self()

    first =
      spawn(fn ->
        r =
          try do
            Glider.Turn.call(db, fn ->
              # the second try (its turn) raises before it reaches the handle
              if Process.get(:tried), do: raise("between its turn and its call")
              Process.put(:tried, true)
              Glider.Native.query(db, "MATCH (n:Nope) RETURN count(n)", [])
            end)
          rescue
            e -> {:raised, e}
          end

        send(test, {:first, r})

        receive do
          :never -> :ok
        end
      end)

    assert_receive {:first, {:raised, _}}, 10_000
    # the turn it was sent is passed on after the hold
    second_proceeds(db, "a raise between the turn and the call")
    Process.exit(first, :kill)
  end
end
