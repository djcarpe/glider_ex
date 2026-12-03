# Run with mix run examples/ragentic_graph.exs from the patched glider_ex checkout.
# In a Ragentic action, give these functions the action's workspace-scoped
# graph handle. The in-memory graph below represents a single goal's tasks.
defmodule RagenticGraphExample do
  alias Glider.{Algorithms, Embed, Structure, Vector}

  # A planner can send the class counts to a model, then expand a selected
  # handle for the underlying evidence. Both calls require a fresh keeping.
  def task_evidence(db) do
    with {:ok, _} <- Structure.quotient(db, store: "tasks", by: :property, key: "kind"),
         {:ok, %{rows: [largest]}} <-
           Structure.quotient(db, name: "tasks", limit: 1, fresh: :require) do
      Structure.expand(db, largest["handle"], fresh: :require, limit: 10)
    end
  end

  # Return one bounded step to the action runner. Schedule the next step on
  # the same open graph with the returned cursor. Propagate a replaced run
  # to the caller so it can decide whether to start a new one.
  def index_step(db, cursor) do
    case Embed.wl(db, "task-shape", depth: 2, dims: 64, limit: 64, after: cursor) do
      {:ok, %{complete: false, after: next}} -> {:continue, next}
      {:ok, %{complete: true}} -> Vector.complete(db, "task-shape")
      {:error, reason} -> {:error, reason}
    end
  end

  # A planning action can rank dependency neighbours and request the edges
  # connecting two selected tasks. The caller receives both pages' metadata.
  def dependencies(db, task, prerequisite) do
    with {:ok, ranked} <- Algorithms.ppr(db, [task], types: ["NEEDS"], limit: 10),
         {:ok, tree} <- Algorithms.steiner(db, [task, prerequisite], type: "NEEDS") do
      {:ok, %{ranked: ranked, evidence: tree}}
    end
  end
end

{:ok, db} = Glider.open()

try do
  :ok = Glider.Changes.install(db)
  :ok = Glider.Structure.install(db)
  :ok = Glider.Embed.install(db)
  Glider.run!(db, "CREATE (:Task {kind: 'review'})-[:NEEDS]->(:Task {kind: 'build'})")
  {:ok, %{rows: [_ | _]}} = RagenticGraphExample.task_evidence(db)

  {:ok, %{ranked: %{rows: [_ | _]}, evidence: %{rows: [_ | _]}}} =
    RagenticGraphExample.dependencies(db, 1, 2)

  Stream.unfold({:continue, nil}, fn
    {:continue, cursor} ->
      step = RagenticGraphExample.index_step(db, cursor)
      {step, step}

    _ ->
      nil
  end)
  |> Enum.at(-1)
  |> then(fn result -> {:ok, %{"complete" => true}} = result end)
after
  Glider.close(db)
end
