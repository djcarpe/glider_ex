defmodule Glider.Turn do
  @moduledoc false
  # Waiting for a handle without holding a scheduler (see the header of
  # native/glider_nif/src/lib.rs, point 4).
  #
  # A native call that finds the handle taken joins the handle's line and
  # returns at once with `{:error, {:glider_wait, ticket}}` (for `query/3`,
  # `{:error, {{:glider_wait, ticket}, op}}`). The caller then waits here,
  # in `receive`, for `{:glider_turn, ticket}`, which the handle sends when
  # it is this caller's turn, and calls again. Waiting costs a process
  # blocked in `receive`: no scheduler, no polling.
  #
  # A wait for another process's transaction ends after 60 s with the error
  # it always gave; a wait behind calls that are running (no transaction
  # open) has no limit, as before.

  alias Glider.Native

  # How long a call waits for another process's transaction:
  # `config :glider_ex, transaction_wait: milliseconds` (60 s by default).
  defp limit, do: Application.get_env(:glider_ex, :transaction_wait, 60_000)

  @doc false
  # Run `call` (a zero-arity function making one native call on `db`) until
  # it takes its turn.
  def call(db, call) do
    case call.() do
      {:error, {:glider_wait, ticket}} -> wait(db, call, ticket, deadline(), :plain)
      {:error, {{:glider_wait, ticket}, _op}} -> wait(db, call, ticket, deadline(), :op)
      other -> other
    end
  end

  defp deadline, do: System.monotonic_time(:millisecond) + limit()

  defp wait(db, call, ticket, deadline, shape) do
    left = max(deadline - System.monotonic_time(:millisecond), 0)

    receive do
      {:glider_turn, ^ticket} -> again(db, call, deadline, shape)
    after
      left ->
        case Native.leave(db, ticket) do
          :granted ->
            flush(ticket)
            again(db, call, deadline, shape)

          :left ->
            flush(ticket)
            timed_out(shape)

          :waiting ->
            wait(db, call, ticket, deadline(), shape)
        end
    end
  end

  # Called again after its turn came: it runs, or (the handle was taken
  # again by the transaction's owner, or closed) waits on, keeping the time
  # it has left.
  defp again(db, call, deadline, shape) do
    case call.() do
      {:error, {:glider_wait, ticket}} -> wait(db, call, ticket, deadline, shape)
      {:error, {{:glider_wait, ticket}, _op}} -> wait(db, call, ticket, deadline, shape)
      other -> other
    end
  end

  # The error a call has always given when its wait for another process's
  # transaction ran out; `query/3`'s native call reports `{reason, op}`.
  defp timed_out(:plain), do: {:error, "timed out waiting for another process's transaction"}
  defp timed_out(:op), do: {:error, {"timed out waiting for another process's transaction", nil}}

  defp flush(ticket) do
    receive do
      {:glider_turn, ^ticket} -> :ok
    after
      0 -> :ok
    end
  end
end
