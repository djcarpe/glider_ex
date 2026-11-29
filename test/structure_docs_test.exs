defmodule Glider.StructureDocsTest do
  # Every example in Glider.Structure's documentation runs as written.
  use ExUnit.Case, async: true

  defp examples(text) do
    text
    |> String.split("\n\n")
    |> Enum.filter(&String.starts_with?(&1, "    "))
    |> Enum.map_join("\n", fn block ->
      block |> String.split("\n") |> Enum.map_join("\n", &String.replace_prefix(&1, "    ", ""))
    end)
  end

  test "the moduledoc's and every function's example run" do
    {:docs_v1, _, _, _, %{"en" => moduledoc}, _, docs} = Code.fetch_docs(Glider.Structure)

    functions =
      for {{:function, name, arity}, _, _, %{"en" => doc}, _} <- docs,
          do: {"#{name}/#{arity}", doc}

    assert length(functions) >= 15

    for {name, doc} <- [{"moduledoc", moduledoc} | functions] do
      code = examples(doc)
      assert code != "", "#{name} has no example"
      Code.eval_string(code)
    end
  end
end
