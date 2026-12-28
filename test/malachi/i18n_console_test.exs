defmodule Malachi.I18n.ConsoleTest do
  use ExUnit.Case, async: true

  alias Malachi.Console.Access
  alias Malachi.I18n
  alias Malachi.I18n.Console

  test "no key is written twice, here or against the API's own texts" do
    keys = Console.keys()
    assert keys -- Enum.uniq(keys) == []
    assert length(I18n.ui_keys()) == length(Enum.uniq(I18n.ui_keys()))
  end

  test "every locale has every text, with the same placeholders" do
    placeholders = fn text -> ~r/%\{(\w+)\}/ |> Regex.scan(text) |> Enum.uniq() |> Enum.sort() end

    for {key, texts} <- Console.texts() do
      assert Enum.sort(Map.keys(texts)) == Enum.sort(I18n.available_locales()), key
      assert [same] = texts |> Map.values() |> Enum.map(placeholders) |> Enum.uniq(), key
      assert is_list(same)
      for {locale, text} <- texts, do: assert(String.trim(text) != "", "#{key} is empty in #{locale}")
    end
  end

  test "a plural has both of its forms" do
    keys = MapSet.new(Console.keys())

    for key <- keys, String.ends_with?(key, ".one") do
      assert MapSet.member?(keys, String.replace_suffix(key, ".one", ".other")), "#{key} has no plural"
    end
  end

  # An address of the interface is answered with the page, so a route of the API at the same address would hide it.
  test "no screen's address is a route of the API" do
    screens = "assets/src/paths.json" |> File.read!() |> JSON.decode!() |> Map.values()
    routes = for {"GET", pattern, _level} <- Access.routes(), pattern not in [[], ["login"]], do: pattern
    assert ["topics", :param, "policy"] in routes

    for screen <- screens, route <- routes do
      segments = String.split(screen, "/", trim: true)
      refute same_address?(segments, route), "#{screen} is also the route #{inspect(route)}"
    end
  end

  defp same_address?([], []), do: true

  defp same_address?([a | rest], [b | others]),
    do: (a == b or b == :param or String.starts_with?(a, ":")) and same_address?(rest, others)

  defp same_address?(_segments, _other_length), do: false
end
