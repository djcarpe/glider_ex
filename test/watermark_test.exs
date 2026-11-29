defmodule Glider.WatermarkTest do
  # Answers in slices read as data (the end row), and the two losses the
  # engine's review found, reproduced through Elixir.
  use ExUnit.Case, async: true

  defp ok!({:ok, answer}), do: answer

  alias Glider.Changes
  alias Glider.Changes.{Change, Slice, Unanswerable}
  alias Glider.Procedure

  defp journaled(path \\ nil) do
    {:ok, db} = if path, do: Glider.open(path), else: Glider.open()
    :ok = Changes.install(db)
    Glider.run!(db, "CREATE (:Seed)")
    db
  end

  defp node_ids(changes), do: for(%Change{kind: :node, id: id} <- changes, do: id)

  defp all(db, rev, opts) do
    Stream.unfold(nil, fn
      :done ->
        nil

      cursor ->
        {:ok, %Slice{} = s} = Changes.since(db, rev, [after: cursor] ++ opts)
        {s, if(s.complete, do: :done, else: s.after)}
    end)
    |> Enum.to_list()
  end

  @tag :tmp_dir
  test "a watermark taken inside a transaction that rolls back and is overtaken loses nothing",
       %{tmp_dir: dir} do
    db = journaled(Path.join(dir, "w.gldb"))
    {:ok, rev0} = Glider.revision(db)

    {:error, :undo} =
      Glider.transaction(db, fn ->
        for i <- 1..20, do: Glider.run!(db, "CREATE (:Pending {i: $i})", i: i)
        # answered inside the transaction, about committed changes only
        assert {:ok, %Slice{changes: [], complete: true, complete_up_to: kept}} =
                 Changes.since(db, rev0)

        assert [] = db |> Changes.stream(rev0) |> ok!() |> Enum.to_list()
        send(self(), {:kept, kept})
        # and the transaction carries on
        assert {:ok, 1} = Glider.run(db, "CREATE (:StillWritable)")
        Glider.rollback(db, :undo)
      end)

    assert_received {:kept, kept}
    # the watermark was the committed revision, not a pending position
    assert kept == rev0

    # overtaken: later commits run past the rolled-back positions
    for i <- 1..40, do: Glider.run!(db, "CREATE (:Later {i: $i})", i: i)
    {:ok, now} = Glider.revision(db)

    {:ok, %Slice{changes: changes, complete: true, complete_up_to: up_to}} =
      Changes.since(db, kept)

    assert up_to == now
    assert length(node_ids(changes)) == 40

    assert db |> Changes.stream(kept, kinds: [:node]) |> ok!() |> Enum.to_list() |> length() ==
             40
  end

  test "a commit between two slices to an id already passed is listed from the watermark" do
    db = journaled()
    {:ok, rev0} = Glider.revision(db)
    for i <- 1..5, do: Glider.run!(db, "CREATE (:N {i: $i})", i: i)

    {:ok, %Slice{changes: first, complete: false, after: cursor, complete_up_to: w1}} =
      Changes.since(db, rev0, kinds: [:node], limit: 2)

    [passed | _] = node_ids(first)
    # committed between the slices, to an id the cursor has passed
    Glider.run!(db, "MATCH (n) WHERE id(n) = $id SET n.touched = true", id: passed)

    rest = all(db, rev0, kinds: [:node], limit: 2, after: cursor)
    last = List.last(rest)
    assert last.complete
    # the answer is complete up to its first slice's watermark, not past it
    assert last.complete_up_to == w1
    assert length(node_ids(first ++ Enum.flat_map(rest, & &1.changes))) == 5

    # so the next question from it lists the change
    {:ok, %Slice{changes: again}} = Changes.since(db, last.complete_up_to, kinds: [:node])
    assert passed in node_ids(again)
  end

  test "the stream follows the sealed cursor and the next question finds a change it passed" do
    db = journaled()
    {:ok, rev0} = Glider.revision(db)
    for i <- 1..6, do: Glider.run!(db, "CREATE (:N {i: $i})", i: i)

    slices =
      db
      |> Changes.stream(rev0, kinds: [:node], limit: 2, partial: true)
      |> ok!()
      |> Stream.with_index()
      |> Enum.map(fn {%Slice{changes: [%Change{id: id} | _]} = s, i} ->
        # the second slice is not fetched yet
        if i == 0, do: Glider.run!(db, "MATCH (n) WHERE id(n) = $id SET n.x = 1", id: id)
        s
      end)

    seen = slices |> Enum.flat_map(& &1.changes) |> node_ids()
    assert length(seen) == 6
    last = List.last(slices)
    assert last.complete
    # the watermark is the first slice's, so the change it passed is listed
    assert last.complete_up_to == hd(slices).complete_up_to
    {:ok, %Slice{changes: again}} = Changes.since(db, last.complete_up_to, kinds: [:node])
    assert node_ids(again) == [hd(seen)]
  end

  test "with partial: true a stream ends with Unanswerable, as data, when the journal stops between slices" do
    db = journaled()
    {:ok, rev0} = Glider.revision(db)
    for i <- 1..6, do: Glider.run!(db, "CREATE (:N {i: $i})", i: i)

    elements =
      db
      |> Changes.stream(rev0, kinds: [:node], limit: 2, partial: true)
      |> ok!()
      |> Stream.with_index()
      |> Enum.map(fn {element, i} ->
        if i == 0 do
          {:ok, now} = Glider.revision(db)
          {:ok, %{released: n}} = Changes.release(db, now)
          assert n > 0
        end

        element
      end)

    assert [%Slice{complete: false}, %Unanswerable{} = e] = elements
    assert e.reason == :released and e.revision == rev0 and is_integer(e.oldest)
  end

  test "a stream stopped by a failure is carried on from the last cursor it gave" do
    db = journaled()
    {:ok, rev0} = Glider.revision(db)
    for i <- 1..6, do: Glider.run!(db, "CREATE (:N {i: $i})", i: i)
    whole = db |> Changes.stream(rev0, kinds: [:node], limit: 2) |> ok!() |> Enum.to_list()

    [first] =
      db |> Changes.stream(rev0, kinds: [:node], limit: 2, partial: true) |> ok!() |> Enum.take(1)

    rest =
      db
      |> Changes.stream(rev0, kinds: [:node], limit: 2, after: first.after)
      |> ok!()
      |> Enum.to_list()

    assert first.changes ++ rest == whole
  end

  test "a cursor is passed back as given and is good only for its question" do
    db = journaled()
    {:ok, rev0} = Glider.revision(db)
    Glider.run!(db, "CREATE (:A)-[:R]->(:B)")

    {:ok, %Slice{after: cursor}} = Changes.since(db, rev0, kinds: [:node], limit: 1)
    assert is_binary(cursor)
    assert {:ok, %Slice{}} = Changes.since(db, rev0, kinds: [:node], limit: 1, after: cursor)
    assert {:error, reason} = Changes.since(db, rev0, kinds: [:edge], after: cursor)
    assert is_binary(reason)
  end

  defp end_json(fields \\ %{}) do
    base = %{
      "answered" => true,
      "complete" => true,
      "next" => nil,
      "reason" => nil,
      "oldest" => nil,
      "watermark" => nil,
      "kept" => nil,
      "revision" => nil,
      "fresh" => nil
    }

    base |> Map.merge(fields) |> Enum.reject(&(elem(&1, 1) == :drop)) |> Map.new() |> json()
  end

  defp json(map) do
    inner =
      Enum.map_join(map, ",", fn {k, v} ->
        val =
          case v do
            nil -> "null"
            v when is_binary(v) -> ~s("#{v}")
            v -> to_string(v)
          end

        ~s("#{k}":#{val})
      end)

    "{" <> inner <> "}"
  end

  defp result(columns, rows), do: %{columns: columns, rows: rows, message: nil}

  defp broken(r) do
    assert {:error, msg} = Procedure.split_end(r, "x")
    assert msg =~ "x broke the end-row contract"
    msg
  end

  test "the end-row reader accepts the nine-field contract" do
    good = end_json(%{"kept" => "0123456789abcdef", "revision" => 7, "fresh" => "stale"})

    assert {:ok, %{columns: ["id"], rows: [[1]], end: e}} =
             Procedure.split_end(result(["id", "slice"], [[1, nil], [nil, good]]), "x")

    assert %{answered: true, complete: true, kept: "0123456789abcdef", revision: 7, fresh: :stale} =
             e

    cannot = end_json(%{"answered" => false, "complete" => false, "reason" => "replaced"})

    assert {:ok, %{end: %{reason: :replaced}}} =
             Procedure.split_end(result(["slice"], [[cannot]]), "x")
  end

  test "an answer that breaks the end-row contract is an error that says how" do
    assert broken(result(["revision"], [[1]])) =~ "no slice column"
    assert broken(result(["a", "slice"], [])) =~ "no end row"
    # the review's R2: two end rows
    more = end_json(%{"complete" => false, "next" => "x"})

    two =
      result(["id", "color", "slice"], [[1, "a", nil], [nil, nil, more], [nil, nil, end_json()]])

    assert broken(two) =~ "row 2 of 3 has a slice that is not null"
    # R3: a body row whose slice is not null
    assert broken(result(["id", "slice"], [[1, "not null"], [nil, end_json()]])) =~ "row 1"
    assert broken(result(["a", "slice"], [[nil, 1]])) =~ "slice is not text"
    assert broken(result(["a", "slice"], [[1, end_json()]])) =~ "own columns are not null"
    assert broken(result(["slice"], [["[1]"]])) =~ "not a JSON object"
    # R4: answered, not complete, no cursor
    assert broken(result(["slice"], [[end_json(%{"complete" => false})]])) =~ "neither complete"
    # R5: fields missing, and fields the contract has not
    assert broken(result(["slice"], [[end_json(%{"watermark" => :drop, "kept" => :drop})]])) =~
             "lacks"

    extra = String.replace(end_json(), "}", ~s(,"later":1}))
    assert broken(result(["slice"], [[extra]])) =~ "later"
    # vocabularies: an unknown reason or freshness is named, never passed through
    gremlins = end_json(%{"answered" => false, "complete" => false, "reason" => "gremlins"})
    assert broken(result(["slice"], [[gremlins]])) =~ "gremlins"
    assert broken(result(["slice"], [[end_json(%{"fresh" => "tepid"})]])) =~ "tepid"
    # types
    assert broken(result(["slice"], [[end_json(%{"complete" => "yes"})]])) =~ "complete"
    assert broken(result(["slice"], [[end_json(%{"revision" => -1})]])) =~ "revision"
    assert broken(result(["slice"], [[end_json(%{"kept" => "ABC"})]])) =~ "kept"
    # combinations the documents rule out
    assert broken(result(["slice"], [[end_json(%{"next" => "c"})]])) =~ "complete, yet a cursor"

    assert broken(result(["slice"], [[end_json(%{"reason" => "stale"})]])) =~
             "answered, with a reason"

    assert broken(result(["slice"], [[end_json(%{"answered" => false, "complete" => false})]])) =~
             "no reason"

    cannot = %{"answered" => false, "reason" => "stale"}
    assert broken(result(["slice"], [[end_json(cannot)]])) =~ "yet complete"

    assert broken(
             result(["slice"], [
               [end_json(Map.merge(cannot, %{"complete" => false, "next" => "c"}))]
             ])
           ) =~
             "yet a cursor"

    with_rows = end_json(Map.put(cannot, "complete", false))
    assert broken(result(["id", "slice"], [[1, nil], [nil, with_rows]])) =~ "with columns or rows"
    assert broken(result(["slice"], [[end_json(%{"kept" => "0123456789abcdef"})]])) =~ "freshness"

    journal = %{
      "answered" => false,
      "complete" => false,
      "reason" => "cap",
      "kept" => "0123456789abcdef",
      "fresh" => "fresh"
    }

    assert broken(result(["slice"], [[end_json(journal)]])) =~ "journal"
  end

  test "every row has exactly the table's width" do
    # the second review's E1: a row narrower than the columns
    narrow = result(["id", "color", "slice"], [[1, nil], [nil, nil, end_json()]])
    assert broken(narrow) =~ "row 1 has 2 cells for 3 columns"
    wide = result(["id", "slice"], [[1, 2, nil], [nil, end_json()]])
    assert broken(wide) =~ "row 1 has 3 cells"
    short_end = result(["id", "slice"], [[1, nil], [end_json()]])
    assert broken(short_end) =~ "row 2 has 1 cells"
  end

  test "the fields a procedure does not fill must be null, and those it fills must be there" do
    {:ok, %{end: journal}} =
      Procedure.split_end(
        result(["slice"], [[end_json(%{"watermark" => 3, "oldest" => 1})]]),
        "x"
      )

    assert :ok = Procedure.fills(journal, "changes.since", :any)
    # the second review's E4: freshness on the journal
    for f <- [
          %{"fresh" => "stale"},
          %{"kept" => "0123456789abcdef", "fresh" => "fresh"},
          %{"revision" => 3}
        ] do
      {:ok, %{end: e}} =
        Procedure.split_end(
          result(["slice"], [[end_json(Map.merge(%{"watermark" => 3}, f))]]),
          "x"
        )

      assert {:error, msg} = Procedure.fills(e, "changes.since", :any)
      assert msg =~ "the journal's end row names"
    end

    {:ok, %{end: no_watermark}} = Procedure.split_end(result(["slice"], [[end_json()]]), "x")
    assert {:error, _} = Procedure.fills(no_watermark, "changes.since", :any)

    computed = %{"revision" => 5, "fresh" => "fresh"}
    {:ok, %{end: ok}} = Procedure.split_end(result(["slice"], [[end_json(computed)]]), "x")
    assert :ok = Procedure.fills(ok, "structure.colors", :computed)
    assert {:error, _} = Procedure.fills(ok, "structure.read", :kept)

    for f <- [%{"watermark" => 3}, %{"oldest" => 1}] do
      {:ok, %{end: e}} =
        Procedure.split_end(result(["slice"], [[end_json(Map.merge(computed, f))]]), "x")

      assert {:error, msg} = Procedure.fills(e, "structure.colors", :computed)
      assert msg =~ "only the change journal gives"
    end

    {:ok, %{end: bare}} = Procedure.split_end(result(["slice"], [[end_json()]]), "x")
    assert {:error, msg} = Procedure.fills(bare, "check.run", :computed)
    assert msg =~ "revision and freshness"

    kept = Map.merge(computed, %{"kept" => "0123456789abcdef"})
    {:ok, %{end: k}} = Procedure.split_end(result(["slice"], [[end_json(kept)]]), "x")
    assert :ok = Procedure.fills(k, "structure.read", :kept)
    assert {:error, _} = Procedure.fills(k, "structure.colors", :computed)
  end

  test "nothing about a slice is read from the message" do
    for file <- ~w(lib/glider/changes.ex lib/glider/check.ex lib/glider/procedure.ex) do
      source = File.read!(file)
      refute source =~ "Regex", file
      refute source =~ "String.contains?", file
      refute source =~ ~r/message\s*=~/, file
    end
  end
end
