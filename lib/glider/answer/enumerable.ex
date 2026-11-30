defimpl Enumerable, for: Glider.Answer do
  def reduce(%Glider.Answer{items: items}, acc, fun), do: Enumerable.reduce(items, acc, fun)
  def count(_answer), do: {:error, __MODULE__}
  def member?(_answer, _element), do: {:error, __MODULE__}
  def slice(_answer), do: {:error, __MODULE__}
end
