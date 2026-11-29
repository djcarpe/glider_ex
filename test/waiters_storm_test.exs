defmodule Glider.WaitersStormTest do
  # A storm on one handle and on several: processes doing transactions
  # (committed and rolled back), writes and reads at random, with a short
  # transaction wait so that waiters time out, and a killer taking out
  # waiters and owners alike. For every seed: every call returns within its
  # wait plus a margin, no update that reported success is lost and none
  # that did not is half there, no handle is left owned by nobody alive,
  # and nothing deadlocks.
  use ExUnit.Case, async: false

  @moduletag timeout: 900_000

  # the transaction wait, by seed: short enough that waiters time out
  @waits [30, 80, 300]
  @margin 3_000
  @workers 24
  @actions 25

  defp worker(test, dbs, seed, w) do
    :rand.seed(:exsss, {seed, w, 7})

    for a <- 1..@actions do
      {i, db} = Enum.random(dbs)
      tag = "#{seed}-#{w}-#{a}"

      case :rand.uniform(10) do
        n when n <= 4 ->
          parts = :rand.uniform(3)
          rollback? = :rand.uniform(4) == 1
          send(test, {:attempt, i, tag, parts})

          {t, r} =
            :timer.tc(fn ->
              Glider.transaction(db, fn ->
                for p <- 1..parts do
                  Glider.run!(db, "CREATE (:T {tag: $t, part: $p})", t: tag, p: p)
                  if :rand.uniform(3) == 1, do: Process.sleep(:rand.uniform(20))
                end

                if rollback?, do: Glider.rollback(db, :no), else: :done
              end)
            end)

          # a transaction's own time is its work; only waiting is bounded
          send(test, {:took, :transaction, div(t, 1000)})
          if r == {:ok, :done}, do: send(test, {:committed, i, tag, parts})

          if r == {:error, "timed out waiting for another process's transaction"},
            do: send(test, :timeout)

        n when n <= 7 ->
          send(test, {:attempt_write, i, tag})
          {t, r} = :timer.tc(fn -> Glider.query(db, "CREATE (:U {tag: $t})", t: tag) end)
          send(test, {:took, :call, div(t, 1000)})
          if match?({:ok, _}, r), do: send(test, {:written, i, tag})

          if r == {:error, "timed out waiting for another process's transaction"},
            do: send(test, :timeout)

        _ ->
          {t, _} = :timer.tc(fn -> Glider.query(db, "MATCH (n) RETURN count(n)") end)
          send(test, {:took, :call, div(t, 1000)})
      end
    end

    send(test, {:finished, w})
  end

  defp collect(acc) do
    receive do
      msg -> collect([msg | acc])
    after
      0 -> acc
    end
  end

  for seed <- 1..String.to_integer(System.get_env("GLIDER_STORM_SEEDS", "20")) do
    test "storm, seed #{seed}" do
      seed = unquote(seed)
      wait = Enum.at(@waits, rem(seed, 3))
      Application.put_env(:glider_ex, :transaction_wait, wait)
      on_exit(fn -> Application.delete_env(:glider_ex, :transaction_wait) end)
      :rand.seed(:exsss, {seed, 0, 0})
      handles = if rem(seed, 2) == 0, do: 1, else: 3
      dbs = for i <- 1..handles, do: {i, elem(Glider.open(), 1)}
      test = self()

      pids = for w <- 1..@workers, do: spawn(fn -> worker(test, dbs, seed, w) end)

      killer =
        spawn(fn ->
          :rand.seed(:exsss, {seed, 99, 0})

          for _ <- 1..8 do
            Process.sleep(:rand.uniform(60))
            Process.exit(Enum.random(pids), :kill)
          end
        end)

      refs = Enum.map(pids, &Process.monitor/1)
      for ref <- refs, do: assert_receive({:DOWN, ^ref, :process, _, _}, 120_000)
      kref = Process.monitor(killer)
      assert_receive {:DOWN, ^kref, :process, _, _}, 10_000

      msgs = collect([])
      finished = length(for {:finished, _} <- msgs, do: 1)

      IO.puts(
        "storm #{seed}: wait #{wait} ms, #{handles} handle(s), #{length(for {:committed, _, _, _} <- msgs, do: 1)} committed, " <>
          "#{length(for {:written, _, _} <- msgs, do: 1)} written, #{length(for :timeout <- msgs, do: 1)} timed out, " <>
          "#{@workers - finished} workers killed"
      )

      # every call returned within its wait plus a margin
      for {:took, :call, t} <- msgs, do: assert(t <= wait + @margin, "a call took #{t} ms")

      for {i, db} <- dbs do
        # nobody alive holds it, and it is free at once
        {t, r} = :timer.tc(fn -> Glider.transaction(db, fn -> :free end) end)
        assert r == {:ok, :free} and t < 1_000_000
        assert Glider.Native.waiting(db) == 0

        tags =
          Glider.all(db, "MATCH (t:T) RETURN t.tag, count(t)")
          |> Map.new(fn [tag, n] -> {tag, n} end)

        attempted = for {:attempt, ^i, tag, parts} <- msgs, into: %{}, do: {tag, parts}
        committed = for {:committed, ^i, tag, parts} <- msgs, do: {tag, parts}

        # no committed transaction is lost, or present in part
        for {tag, parts} <- committed, do: assert(Map.get(tags, tag) == parts, "lost #{tag}")
        # nothing is there that was not attempted, and nothing in part
        for {tag, n} <- tags do
          assert Map.has_key?(attempted, tag), "#{tag} was never attempted"
          assert n == attempted[tag], "#{tag} is there in part: #{n} of #{attempted[tag]}"
        end

        written = for {:written, ^i, tag} <- msgs, do: tag
        tried = MapSet.new(for {:attempt_write, ^i, tag} <- msgs, do: tag)
        present = Glider.all(db, "MATCH (u:U) RETURN u.tag") |> List.flatten() |> MapSet.new()
        for tag <- written, do: assert(tag in present, "lost write #{tag}")
        assert MapSet.subset?(present, tried)
      end
    end
  end
end
