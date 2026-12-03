defmodule Glider.Procedure do
  @moduledoc false
  # Running one engine statement for a typed wrapper (`Glider.Changes`,
  # `Glider.Check`, `Glider.Structure`, `Glider.health/2`): arguments allow-listed and sent as
  # `$` parameters, the statement budget and result caps passed through, and
  # a `[:glider, :query, ...]` span with the procedure named.

  import Bitwise

  alias Glider.Native

  @budget [:max_millis, :max_steps]

  @doc false
  # The options every wrapper takes besides the procedure's own arguments.
  def budget_opts, do: @budget

  @doc false
  # `CALL <procedure>(k: $k, ...)` for the `args` (nil values dropped), run
  # with `opts` (`:max_millis`, `:max_steps`, and the result caps
  # `:max_rows`, `:max_bytes` a wrapper sets for its procedure; `probe: true`
  # for a statement that writes nothing, whose failure leaves the caller's
  # transaction alone and which leaves a recorded read error in place).
  def call(db, procedure, args, opts) do
    args = Enum.reject(args, fn {_, v} -> is_nil(v) end)
    list = Enum.map_join(args, ", ", fn {k, _} -> "#{k}: $#{k}" end)
    params = Enum.map(args, fn {k, v} -> {Atom.to_string(k), param(v)} end)
    statement(db, "CALL #{procedure}(#{list})", params, procedure, opts)
  end

  @doc false
  # A statement that is not a procedure call (`STATS`, `SHOW EXTENSIONS`).
  def statement(db, q, params, procedure, opts) do
    meta = %{db: db, query: q, procedure: procedure}

    :telemetry.span([:glider, :query], meta, fn ->
      result =
        Native.query_bounded(
          db,
          q,
          params,
          Keyword.get(opts, :max_rows, 10_000),
          Keyword.get(opts, :max_bytes, 8 <<< 20),
          false,
          {budget(opts, :max_millis), budget(opts, :max_steps)},
          Keyword.get(opts, :probe, false)
        )

      operation = q |> String.split(" ", parts: 2) |> hd()

      case result do
        {:ok, r} ->
          rows = length(r.rows)
          stop = Map.merge(meta, %{result: :ok, operation: operation})
          {{:ok, r}, %{rows: rows, touched: Map.get(r, :touched, 0)}, stop}

        {:error, reason} ->
          stop = Map.merge(meta, %{result: :error, operation: operation, error: reason})
          {{:error, reason}, %{}, stop}
      end
    end)
  end

  # ------------------------------------------------------------ answers in slices
  #
  # The one place that knows the end row (glider's docs/EXTENSIONS.md,
  # "Answers in slices"). A procedure that answers a piece at a time ends its
  # table with a `slice` column, null on every row but the last, whose value
  # is a JSON object with exactly nine fields: answered, complete, next,
  # reason, oldest, watermark, kept, revision, fresh. This reader accepts
  # exactly that contract and names whatever breaks it; nothing here reads
  # the message.

  @fields ~w(answered complete next reason oldest watermark kept revision fresh)

  @reasons %{
    "not_installed" => :not_installed,
    "installed" => :installed,
    "released" => :released,
    "cap" => :cap,
    "cleared" => :cleared,
    "reset" => :reset,
    "ahead" => :ahead,
    "restarting" => :restarting,
    "stale" => :stale,
    "replaced" => :replaced,
    "keep_again" => :keep_again,
    "moved" => :moved
  }

  @journal [:not_installed, :installed, :released, :cap, :cleared, :reset, :ahead, :restarting]

  @freshness %{"fresh" => :fresh, "stale" => :stale, "unknown" => :unknown}

  @doc false
  # The change journal's reasons (the rest are a kept record's).
  def journal_reasons, do: @journal

  @doc false
  # `call/4` for a procedure that ends with the end row: `{:ok, %{columns:,
  # rows:, end:, message:, touched:}}` with the `slice` column and the end
  # row taken off, `end` the end row as a map with atom keys (`reason` and
  # `fresh` atoms of the engine's fixed sets). A result that breaks the
  # contract is `{:error, reason}` saying how, never an answer.
  #
  # `opts` may carry `expect:` (taken off before the call): `:kept` (an
  # answer about a kept record: `kept` must be named), `:computed` (no
  # `kept`), or `:any`. Every answer is also held to what the documents
  # say its procedure fills: the journal (`changes.since`) fills `oldest`
  # and `watermark` and never `kept`, `revision` or `fresh`; every other
  # procedure the reverse, and an answered slice of one says its
  # `revision` and `fresh`.
  def sliced(db, procedure, args, opts) do
    {expect, opts} = Keyword.pop(opts, :expect, :any)

    with {:ok, r} <- call(db, procedure, args, opts),
         {:ok, a} <- split_end(r, procedure),
         :ok <- fills(a.end, procedure, expect),
         do: {:ok, a}
  end

  @doc false
  # One native page, including a writing run's progress or a structured refusal.
  def page(db, name, opts, allowed, flags) do
    with {:ok, args, budget} <- split(opts, allowed, name),
         :ok <- positive(args[:limit], "limit:"),
         {:ok, answer} <- sliced(db, name, args, flags ++ budget) do
      e = answer.end
      facts = Map.take(e, [:kept, :revision, :fresh])

      page =
        Map.merge(facts, %{
          rows: maps(answer.columns, answer.rows),
          complete: e.complete,
          after: e.next,
          message: answer.message
        })

      if e.answered, do: {:ok, page}, else: {:error, Map.put(page, :reason, e.reason)}
    end
  end

  @doc false
  def split_end(%{columns: columns, rows: rows} = r, procedure) do
    with {:ok, own} <- own_columns(columns, procedure),
         {:ok, body, last} <- last_row(rows, procedure),
         :ok <- widths(rows, length(columns), procedure),
         :ok <- body_rows(body, procedure),
         {:ok, end_} <- end_row(last, length(own), procedure),
         :ok <- cannot_shape(end_, own, body, procedure) do
      {:ok,
       %{
         columns: own,
         rows: Enum.map(body, &Enum.drop(&1, -1)),
         end: end_,
         message: Map.get(r, :message),
         touched: Map.get(r, :touched, 0)
       }}
    end
  end

  @doc false
  # What the documents say `procedure` fills (see `sliced/4`).
  def fills(e, "changes.since" = procedure, _expect) do
    cond do
      e.kept != nil or e.revision != nil or e.fresh != nil ->
        broken(procedure, "the journal's end row names a kept record, a revision or freshness")

      e.answered and not is_integer(e.watermark) ->
        broken(procedure, "an answer without a watermark")

      true ->
        :ok
    end
  end

  def fills(e, procedure, expect) do
    cond do
      e.oldest != nil or e.watermark != nil ->
        broken(procedure, "oldest or watermark, which only the change journal gives")

      not e.answered ->
        :ok

      not is_integer(e.revision) or e.fresh == nil ->
        broken(procedure, "an answer without its revision and freshness")

      expect == :kept and e.kept == nil ->
        broken(procedure, "an answer about a kept record that does not name the keeping")

      expect == :computed and e.kept != nil ->
        broken(procedure, "an answer computed in the call that names a kept record")

      true ->
        :ok
    end
  end

  defp widths(rows, width, procedure) do
    case Enum.find_index(rows, &(length(&1) != width)) do
      nil ->
        :ok

      i ->
        broken(
          procedure,
          "row #{i + 1} has #{length(Enum.at(rows, i))} cells for #{width} columns"
        )
    end
  end

  defp broken(procedure, what), do: {:error, "#{procedure} broke the end-row contract: #{what}"}

  defp own_columns(columns, procedure) do
    case Enum.split(columns, -1) do
      {own, ["slice"]} -> {:ok, own}
      _ -> broken(procedure, "no slice column last (columns #{inspect(columns)})")
    end
  end

  defp last_row([], procedure), do: broken(procedure, "no end row")

  defp last_row(rows, _procedure) do
    {body, [last]} = Enum.split(rows, -1)
    {:ok, body, last}
  end

  defp body_rows(body, procedure) do
    case Enum.find_index(body, &(List.last(&1) != nil)) do
      nil -> :ok
      i -> broken(procedure, "row #{i + 1} of #{length(body) + 1} has a slice that is not null")
    end
  end

  defp end_row(last, own, procedure) do
    {cells, [json]} = Enum.split(last, -1)

    cond do
      length(cells) != own ->
        broken(procedure, "the end row has #{length(cells)} cells, not #{own}")

      not Enum.all?(cells, &is_nil/1) ->
        broken(procedure, "the end row's own columns are not null")

      not is_binary(json) ->
        broken(procedure, "the end row's slice is not text: #{inspect(json)}")

      true ->
        fields(json, procedure)
    end
  end

  defp fields(json, procedure) do
    with {:ok, j} <- decode(json, procedure),
         :ok <- exactly(j, procedure),
         {:ok, e} <- typed(j, procedure),
         :ok <- combination(e, procedure) do
      {:ok, e}
    end
  end

  defp decode(json, procedure) do
    case (try do
            :json.decode(json)
          rescue
            _ -> :bad
          end) do
      %{} = j -> {:ok, Map.new(j, fn {k, v} -> {k, if(v == :null, do: nil, else: v)} end)}
      _ -> broken(procedure, "the end row's slice is not a JSON object: #{inspect(json)}")
    end
  end

  defp exactly(j, procedure) do
    case {@fields -- Map.keys(j), Map.keys(j) -- @fields} do
      {[], []} ->
        :ok

      {[], extra} ->
        broken(
          procedure,
          "the end row has fields the contract does not: #{Enum.join(extra, ", ")}"
        )

      {missing, _} ->
        broken(procedure, "the end row lacks #{Enum.join(missing, ", ")}")
    end
  end

  defp typed(j, procedure) do
    with {:ok, answered} <- typed(j, "answered", &is_boolean/1, procedure),
         {:ok, complete} <- typed(j, "complete", &is_boolean/1, procedure),
         {:ok, next} <- typed(j, "next", &(is_nil(&1) or is_binary(&1)), procedure),
         {:ok, oldest} <- typed(j, "oldest", &nat?/1, procedure),
         {:ok, watermark} <- typed(j, "watermark", &nat?/1, procedure),
         {:ok, revision} <- typed(j, "revision", &nat?/1, procedure),
         {:ok, kept} <- typed(j, "kept", &(is_nil(&1) or &1 =~ ~r/\A[0-9a-f]{16}\z/), procedure),
         {:ok, reason} <- vocabulary(j["reason"], @reasons, "reason", procedure),
         {:ok, fresh} <- vocabulary(j["fresh"], @freshness, "fresh", procedure) do
      {:ok,
       %{
         answered: answered,
         complete: complete,
         next: next,
         reason: reason,
         oldest: oldest,
         watermark: watermark,
         kept: kept,
         revision: revision,
         fresh: fresh
       }}
    end
  end

  defp typed(j, field, ok?, procedure) do
    v = Map.fetch!(j, field)

    if ok?.(v),
      do: {:ok, v},
      else: broken(procedure, "the end row's #{field} is #{inspect(v)}")
  rescue
    _ -> broken(procedure, "the end row's #{field} is #{inspect(Map.get(j, field))}")
  end

  defp nat?(v), do: is_nil(v) or (is_integer(v) and v >= 0)

  defp vocabulary(nil, _table, _field, _procedure), do: {:ok, nil}

  defp vocabulary(name, table, field, procedure) when is_binary(name) do
    case Map.fetch(table, name) do
      {:ok, atom} ->
        {:ok, atom}

      :error ->
        broken(procedure, "the end row's #{field} #{inspect(name)} is not one this binding knows")
    end
  end

  defp vocabulary(other, _table, field, procedure),
    do: broken(procedure, "the end row's #{field} is #{inspect(other)}")

  # The combinations the documents allow.
  defp combination(%{answered: true, reason: r}, procedure) when r != nil,
    do: broken(procedure, "answered, with a reason (#{r})")

  defp combination(%{answered: false, reason: nil}, procedure),
    do: broken(procedure, "not answered, and no reason")

  defp combination(%{answered: false, complete: true}, procedure),
    do: broken(procedure, "not answered, yet complete")

  defp combination(%{answered: false, next: n}, procedure) when n != nil,
    do: broken(procedure, "not answered, yet a cursor")

  defp combination(%{answered: true, complete: true, next: n}, procedure) when n != nil,
    do: broken(procedure, "complete, yet a cursor")

  defp combination(%{answered: true, complete: false, next: nil}, procedure),
    do: broken(procedure, "neither complete nor a cursor to go on from")

  defp combination(%{kept: k, fresh: nil}, procedure) when k != nil,
    do: broken(procedure, "a kept record without its freshness")

  defp combination(%{reason: r} = e, procedure) when r in @journal and e.kept != nil,
    do: broken(procedure, "a journal's reason (#{r}) about a kept record")

  defp combination(_e, _procedure), do: :ok

  # "Cannot answer" has no rows and no column but slice.
  defp cannot_shape(%{answered: false}, own, body, procedure) when own != [] or body != [],
    do: broken(procedure, "not answered, yet with columns or rows")

  defp cannot_shape(_e, _own, _body, _procedure), do: :ok

  @doc false
  # One answer in slices, as a `Glider.Answer`. The first slice is fetched
  # now: `fetch.(cursor)` (the caller's `after:` or nil) returns `{:ok,
  # slice, %{complete:, next:}}` or `{:error, reason}`, and an error of the
  # first slice is the call's `{:error, reason}`. `facts.(slice)` gives the
  # answer's facts (kept, revision, fresh, watermark) from it. The rest is
  # read lazily, following `next` exactly as given, and stops after the
  # slice that says it is complete.
  #
  # By default (`partial: false`) the answer yields `items.(slice)` for each
  # slice, and raises when a later slice cannot be had: an exception struct
  # (a reason the engine gave as data, or `Glider.Moved`) as it is,
  # anything else as `Glider.Error`. A later slice whose facts differ from
  # the first's (`same.(first_facts, facts)` not `:ok`) raises what `same`
  # returns. So whatever a caller writes gets the whole answer about the
  # state the facts describe, or an exception.
  #
  # With `partial: true` it yields the slices themselves and, when the
  # engine cannot go on, that struct as the last element; only a failure
  # that is not data (a budget stop, a bad argument) raises.
  #
  # A `fetch` of arity 2 is also given the first slice's facts (nil for the
  # first slice itself).
  def answer(procedure, start, fetch, facts, items, same, partial?) do
    fetch =
      if is_function(fetch, 2), do: fetch, else: fn cursor, _first -> fetch.(cursor) end

    with {:ok, first, end_} <- fetch.(start, nil) do
      f = facts.(first)

      rest =
        Stream.resource(
          fn -> if end_.complete, do: :done, else: {:next, end_.next} end,
          fn
            :done ->
              {:halt, :done}

            {:next, cursor} ->
              case fetch.(cursor, f) do
                {:ok, slice, e} ->
                  if not partial? do
                    with {:error, ex} <- same.(f, facts.(slice)), do: raise(ex)
                  end

                  {emit(slice, items, partial?), if(e.complete, do: :done, else: {:next, e.next})}

                {:error, %{__exception__: true} = ex} when partial? ->
                  {[ex], :done}

                {:error, %{__exception__: true} = ex} ->
                  raise ex

                {:error, reason} ->
                  raise Glider.Error, message: reason, query: procedure
              end
          end,
          fn _ -> :ok end
        )

      {:ok,
       struct(
         Glider.Answer,
         Map.merge(f, %{
           procedure: procedure,
           partial: partial?,
           items: Stream.concat(emit(first, items, partial?), rest)
         })
       )}
    end
  end

  defp emit(slice, _items, true), do: [slice]
  defp emit(slice, items, false), do: items.(slice)

  @doc false
  # Rows as maps keyed by the engine's column names (binaries from data).
  def maps(columns, rows), do: Enum.map(rows, &(columns |> Enum.zip(&1) |> Map.new()))

  @doc false
  # Split `opts` into the procedure's arguments (`allowed`) and the budget;
  # an option that is neither is an error naming it.
  def split(opts, allowed, what) when is_list(opts) do
    case Enum.reject(Keyword.keys(opts), &(&1 in allowed or &1 in @budget)) do
      [] ->
        {args, budget} = Keyword.split(opts, allowed)
        {:ok, args, budget}

      bad ->
        {:error, "#{what} has no option #{Enum.map_join(bad, ", ", &inspect/1)}"}
    end
  end

  # 0 is "no budget" to the NIF
  defp budget(opts, key) do
    case Keyword.get(opts, key) do
      n when is_integer(n) and n > 0 -> n
      nil -> 0
      other -> raise ArgumentError, "#{key} must be a positive integer, got: #{inspect(other)}"
    end
  end

  @doc false
  # Run `fun` as a span for a wrapper that is not one statement (an install):
  # `[:glider, :query, ...]` with `:procedure` named.
  def span(db, procedure, fun) do
    meta = %{db: db, query: procedure, procedure: procedure}

    :telemetry.span([:glider, :query], meta, fn ->
      case fun.() do
        {:error, reason} = error ->
          {error, %{}, Map.merge(meta, %{result: :error, error: reason})}

        result ->
          {result, %{}, Map.put(meta, :result, :ok)}
      end
    end)
  end

  @doc false
  # A positive whole number, or nil: checked before anything is sent.
  def positive(nil, _what), do: :ok
  def positive(n, _what) when is_integer(n) and n >= 1, do: :ok

  def positive(other, what),
    do: {:error, "#{what} must be a whole number at least 1, got: #{inspect(other)}"}

  defp param(v) when is_atom(v) and not is_boolean(v) and not is_nil(v), do: Atom.to_string(v)
  defp param(v) when is_list(v), do: Enum.map(v, &param/1)
  defp param(v), do: v
end
