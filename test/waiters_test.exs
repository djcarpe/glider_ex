defmodule Glider.WaitersTest do
  # Waiting for a handle costs nothing but the wait: a process waiting for
  # another's transaction (or for a running call) waits in `receive`, holds
  # no scheduler, and gets its turn once, in the order it came.
  use ExUnit.Case, async: false

  @moduletag timeout: 600_000

  defp count(db) do
    {:ok, %{"nodes" => n}} = Glider.stats(db)
    n
  end

  defp ms(fun) do
    {us, r} = :timer.tc(fun)
    {div(us, 1000), r}
  end

  # Wait until `pid` is waiting for its turn (blocked in Glider.Turn).
  defp queued(pid) do
    Enum.find_value(1..2_000, fn _ ->
      case Process.info(pid, :current_function) do
        {:current_function, {Glider.Turn, :wait, 5}} ->
          true

        nil ->
          flunk("#{inspect(pid)} died before it queued")

        _ ->
          Process.sleep(1)
          nil
      end
    end) || flunk("#{inspect(pid)} never queued")
  end

  defp waiters(db, n, test) do
    for i <- 1..n do
      spawn(fn ->
        r = Glider.query(db, "CREATE (:W {i: $i})", i: i)
        send(test, {:done, i, r})
      end)
    end
  end

  defp owner_work(db) do
    for i <- 1..20, do: Glider.run!(db, "CREATE (:O {i: $i})", i: i)
    Glider.all(db, "MATCH (o:O) RETURN count(o)")
  end

  # ------------------------------------------------ 1: a waiter holds nothing

  for n <- [10, 100, 1_000] do
    test "with #{n} waiters the owner, another handle and dirty work run as fast as with none" do
      n = unquote(n)
      {:ok, db} = Glider.open()
      {:ok, other} = Glider.open()
      Glider.run!(other, "CREATE (:X)")
      test = self()
      file = Path.join(System.tmp_dir!(), "glider_waiters_#{System.unique_integer([:positive])}")
      File.write!(file, String.duplicate("x", 65_536))
      on_exit(fn -> File.rm(file) end)

      {alone, {:ok, _}} = ms(fn -> Glider.transaction(db, fn -> owner_work(db) end) end)

      {:ok, timings} =
        Glider.transaction(db, fn ->
          pids = waiters(db, n, test)
          Enum.each(pids, &queued/1)
          {stmts, _} = ms(fn -> owner_work(db) end)
          {second, {:ok, _}} = ms(fn -> Glider.query(other, "MATCH (x:X) RETURN count(x)") end)
          {dirty_io, _} = ms(fn -> File.read!(file) end)
          {:ok, %Glider.Health{waiting: w}} = Glider.health(other)
          assert w == 0
          assert Glider.Native.waiting(db) == n
          %{stmts: stmts, second: second, dirty_io: dirty_io}
        end)

      {commit_and_drain, _} =
        ms(fn -> for _ <- 1..n, do: assert_receive({:done, _, {:ok, _}}, 60_000) end)

      IO.puts(
        "waiters=#{n}: owner alone #{alone} ms; with waiters: owner's statements #{timings.stmts} ms, " <>
          "other handle #{timings.second} ms, dirty I/O #{timings.dirty_io} ms; " <>
          "then all #{n} served in #{commit_and_drain} ms"
      )

      assert timings.stmts <= alone * 5 + 100
      assert timings.second < 100
      assert timings.dirty_io < 100
      assert count(db) == 2 * 20 + n
      assert Glider.Native.waiting(db) == 0
    end
  end

  # ------------------------------------------------ 2: each once, in order

  test "waiters are served once each, in the order they came" do
    {:ok, db} = Glider.open()
    test = self()
    n = 50

    {:ok, :ok} =
      Glider.transaction(db, fn ->
        for i <- 1..n do
          pid =
            spawn(fn ->
              r = Glider.query(db, "CREATE (:W {i: $i})", i: i)
              send(test, {:done, i, r})
            end)

          queued(pid)
        end

        :ok
      end)

    for _ <- 1..n, do: assert_receive({:done, _, {:ok, _}}, 10_000)
    order = Glider.all(db, "MATCH (w:W) RETURN w.i ORDER BY id(w)") |> List.flatten()
    assert order == Enum.to_list(1..n)
  end

  test "a waiter that times out gets the error after the time it asked for and leaves the line" do
    Application.put_env(:glider_ex, :transaction_wait, 300)
    on_exit(fn -> Application.delete_env(:glider_ex, :transaction_wait) end)
    {:ok, db} = Glider.open()
    test = self()

    {:ok, :ok} =
      Glider.transaction(db, fn ->
        early =
          spawn(fn ->
            {t, r} = ms(fn -> Glider.query(db, "CREATE (:Early)") end)
            send(test, {:early, t, r, Process.info(self(), :message_queue_len)})
          end)

        queued(early)
        # one behind it, which must not be disturbed
        late =
          spawn(fn ->
            Application.put_env(:glider_ex, :transaction_wait, 60_000)
            send(test, {:late, Glider.query(db, "CREATE (:Late)")})
          end)

        queued(late)

        assert_receive {:early, t,
                        {:error, "timed out waiting for another process's transaction"},
                        {:message_queue_len, 0}},
                       5_000

        assert t >= 300 and t < 2_000
        assert Glider.Native.waiting(db) == 1
        :ok
      end)

    assert_receive {:late, {:ok, _}}, 5_000
    assert Glider.all(db, "MATCH (n) RETURN labels(n)") == [[["Late"]]]
    assert Glider.Native.waiting(db) == 0
  end

  test "a waiter behind running calls (no transaction) keeps its place past the limit" do
    Application.put_env(:glider_ex, :transaction_wait, 100)
    on_exit(fn -> Application.delete_env(:glider_ex, :transaction_wait) end)
    {:ok, db} = Glider.open()
    for i <- 1..2_000, do: Glider.run!(db, "CREATE (:N {i: $i})", i: i)
    heavy = "MATCH (a:N), (b:N) WHERE a.i = b.i + 100000 RETURN count(*)"
    test = self()
    spawn(fn -> send(test, {:heavy, Glider.query(db, heavy)}) end)
    Process.sleep(20)
    {t, r} = ms(fn -> Glider.query(db, "MATCH (n:N) RETURN count(n)") end)
    assert {:ok, %{rows: [[2_000]]}} = r
    assert_receive {:heavy, {:ok, _}}, 60_000
    IO.puts("behind a running call: waited #{t} ms with a 100 ms transaction limit")
  end

  test "a killed waiter leaves the line and never owns the handle" do
    {:ok, db} = Glider.open()
    test = self()

    {:ok, :ok} =
      Glider.transaction(db, fn ->
        victim =
          spawn(fn ->
            Glider.transaction(db, fn -> Glider.run!(db, "CREATE (:Victim)") end)
            send(test, :victim_ran)
          end)

        queued(victim)

        next =
          spawn(fn -> send(test, {:next, Glider.query(db, "CREATE (:Next)")}) end)

        queued(next)
        ref = Process.monitor(victim)
        Process.exit(victim, :kill)
        assert_receive {:DOWN, ^ref, :process, ^victim, :killed}
        assert Glider.Native.waiting(db) == 1
        :ok
      end)

    assert_receive {:next, {:ok, _}}, 5_000
    refute_received :victim_ran
    assert Glider.all(db, "MATCH (n) RETURN labels(n)") == [[["Next"]]]
    refute Glider.in_transaction?(db)
    assert {:ok, :free} = Glider.transaction(db, fn -> :free end)
  end

  test "an owner that dies mid-transaction is rolled back and the next proceeds at once" do
    {:ok, db} = Glider.open()
    test = self()

    owner =
      spawn(fn ->
        Glider.transaction(db, fn ->
          Glider.run!(db, "CREATE (:Doomed)")
          send(test, :wrote)
          Process.sleep(:infinity)
        end)
      end)

    assert_receive :wrote

    waiter =
      spawn(fn -> send(test, {:waiter, ms(fn -> Glider.query(db, "CREATE (:After)") end)}) end)

    queued(waiter)
    Process.sleep(100)
    Process.exit(owner, :kill)
    assert_receive {:waiter, {t, {:ok, _}}}, 5_000
    assert t < 2_000
    assert Glider.all(db, "MATCH (n) RETURN labels(n)") == [[["After"]]]
  end

  # ------------------------------------------------ 3: idle costs nothing

  test "a handle with 1,000 waiters and an open transaction costs no processor time" do
    {:ok, db} = Glider.open()
    test = self()

    {:ok, :ok} =
      Glider.transaction(db, fn ->
        pids = waiters(db, 1_000, test)
        Enum.each(pids, &queued/1)
        reductions = fn -> Enum.map(pids, &(Process.info(&1, :reductions) |> elem(1))) end
        before = reductions.()
        {runtime_before, _} = :erlang.statistics(:runtime)
        Process.sleep(1_000)
        {runtime_after, _} = :erlang.statistics(:runtime)
        assert reductions.() == before

        assert Enum.all?(pids, fn p ->
                 Process.info(p, :message_queue_len) == {:message_queue_len, 0}
               end)

        assert Glider.Native.waiting(db) == 1_000
        IO.puts("1,000 waiters, 1 s idle: #{runtime_after - runtime_before} ms of processor time")
        assert runtime_after - runtime_before < 200
        :ok
      end)

    for _ <- 1..1_000, do: assert_receive({:done, _, {:ok, _}}, 60_000)
    assert Glider.Native.waiting(db) == 0
  end
end
