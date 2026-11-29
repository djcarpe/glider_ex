# One process reading and writing one handle, no other caller: the cost of
# a call with nobody waiting. Prints the median microseconds a call (best of
# `ROUNDS` rounds of `CALLS` each) for a point read, a write, `query/4` and a
# one-write transaction. Compare two builds by running it in each, pinned
# and alternated, with a second run of one of them as the control:
#
#     LABEL=head MIX_ENV=test taskset -c 2-5 mix run --no-compile bench/uncontended_handle.exs
#
# Environment: LABEL (printed), CALLS (5000), ROUNDS (5), NODES (1000).
calls = String.to_integer(System.get_env("CALLS", "5000"))
rounds = String.to_integer(System.get_env("ROUNDS", "5"))
nodes = String.to_integer(System.get_env("NODES", "1000"))

{:ok, db} = Glider.open()
for i <- 1..nodes, do: Glider.run!(db, "CREATE (:N {i: $i})", i: i)

round = fn f ->
  ts =
    for i <- 1..calls do
      {t, _} = :timer.tc(fn -> f.(i) end)
      t
    end

  Enum.at(Enum.sort(ts), div(calls, 2))
end

measure = fn f -> Enum.min(for _ <- 1..rounds, do: round.(f)) end
key = fn i -> rem(i, nodes) + 1 end

read =
  measure.(fn i -> {:ok, _} = Glider.query(db, "MATCH (n:N {i: $i}) RETURN n.i", i: key.(i)) end)

write = measure.(fn i -> {:ok, _} = Glider.query(db, "CREATE (:W {i: $i})", i: i) end)

bounded =
  measure.(fn i ->
    {:ok, _} = Glider.query(db, "MATCH (n:N {i: $i}) RETURN n.i", %{i: key.(i)}, max_rows: 10)
  end)

tx =
  measure.(fn i ->
    {:ok, _} = Glider.transaction(db, fn -> Glider.run!(db, "CREATE (:T {i: $i})", i: i) end)
  end)

IO.puts(
  "#{System.get_env("LABEL", "run")}: read #{read} us, write #{write} us, query/4 #{bounded} us, transaction #{tx} us"
)
