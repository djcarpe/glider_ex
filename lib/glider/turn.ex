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
  # While a turn is pending, the second in line is sent `{:glider_watch,
  # ticket}`: it waits out the turn's hold and, if the head has not come,
  # has the turn passed on (`Native.pass_over/3`). Only that one process
  # has a timer, and only while a turn is pending.
  #
  # How long a caller waits: by default, a wait for another process's
  # transaction ends after `transaction_wait` (60 s) with the error it
  # always gave, and a wait behind running calls (no transaction open) has
  # no limit. A call given `wait: ms` waits at most that long in all, then
  # gets the same error.

  alias Glider.Native

  @timeout "timed out waiting for another process's transaction"

  # `config :glider_ex, transaction_wait: milliseconds` (60 s by default).
  defp limit, do: Application.get_env(:glider_ex, :transaction_wait, 60_000)

  @doc false
  # How long a turn sent to the head of the line may stay untaken before it
  # passes on: `config :glider_ex, turn_hold: milliseconds` (250 by default).
  def hold, do: Application.get_env(:glider_ex, :turn_hold, 250)

  @doc false
  # Run `call` (a zero-arity function making one native call on `db`) until
  # it takes its turn. `wait` (milliseconds, or nil for the default) bounds
  # the whole wait.
  def call(db, call, wait \\ nil) do
    w = %{db: db, call: call, forced: wait != nil, deadline: deadline(wait), tickets: []}

    try do
      attempt(w, nil)
    catch
      kind, reason ->
        # The call raised (or threw, or exited) while it had a place in the
        # line, perhaps with its turn sent: it gives both up, then goes on.
        abandon(db)
        :erlang.raise(kind, reason, __STACKTRACE__)
    end
  end

  defp abandon(db) do
    case Process.delete({__MODULE__, db}) do
      nil ->
        :ok

      ticket ->
        _ = Native.leave(db, ticket, :abandon)
        flush(ticket)
    end
  end

  defp deadline(nil), do: System.monotonic_time(:millisecond) + limit()
  defp deadline(ms), do: System.monotonic_time(:millisecond) + ms

  defp attempt(w, shape) do
    case w.call.() do
      {:error, {:glider_wait, ticket}} ->
        Process.put({__MODULE__, w.db}, ticket)
        wait(%{w | tickets: [ticket | w.tickets]}, ticket, shape || :plain, nil)

      {:error, {{:glider_wait, ticket}, _op}} ->
        Process.put({__MODULE__, w.db}, ticket)
        wait(%{w | tickets: [ticket | w.tickets]}, ticket, shape || :op, nil)

      other ->
        done(w)
        other
    end
  end

  # Waiting for `ticket`'s turn; `watch` is the time (monotonic ms) at which
  # this waiter, the watcher of a pending turn, asks for it to pass on.
  defp wait(w, ticket, shape, watch) do
    now = System.monotonic_time(:millisecond)
    timeout = max(w.deadline - now, 0)
    watch_in = if watch, do: max(watch - now, 0), else: :infinity

    receive do
      {:glider_turn, ^ticket} ->
        attempt(w, shape)

      {:glider_watch, ^ticket} ->
        wait(w, ticket, shape, now + hold())
    after
      min(timeout, watch_in) ->
        if watch_in != :infinity and watch_in <= timeout do
          case Native.pass_over(w.db, ticket, hold()) do
            {:later, ms} -> wait(w, ticket, shape, System.monotonic_time(:millisecond) + ms)
            :ok -> wait(w, ticket, shape, nil)
          end
        else
          case Native.leave(w.db, ticket, if(w.forced, do: :any, else: :transaction)) do
            :granted ->
              attempt(w, shape)

            :left ->
              done(w)
              timed_out(shape)

            :waiting ->
              wait(%{w | deadline: deadline(nil)}, ticket, shape, watch)
          end
        end
    end
  end

  # The error a call has always given when its wait ran out; `query/3`'s
  # native call reports `{reason, op}`.
  defp timed_out(:plain), do: {:error, @timeout}
  defp timed_out(:op), do: {:error, {@timeout, nil}}

  # A turn or watch note can still be in the mailbox for a ticket (a turn
  # passed on and sent again, a watch for a turn taken meanwhile): none is
  # left behind.
  defp done(w) do
    Process.delete({__MODULE__, w.db})
    Enum.each(w.tickets, &flush/1)
  end

  defp flush(ticket) do
    receive do
      {:glider_turn, ^ticket} -> flush(ticket)
      {:glider_watch, ^ticket} -> flush(ticket)
    after
      0 -> :ok
    end
  end

  @doc false
  # A native call that answers from a thread of its own (it may wait for a
  # running statement or a remote store): it returns `{:glider_reply, id}`
  # at once and the answer comes as `{:glider_reply, id, result}`.
  def reply(call) do
    case call.() do
      {:glider_reply, id} ->
        receive do
          {:glider_reply, ^id, result} -> result
        end

      other ->
        other
    end
  end
end
