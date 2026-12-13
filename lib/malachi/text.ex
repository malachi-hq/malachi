defmodule Malachi.Text do
  @moduledoc """
  Names as text, for an answer that can only carry text. A name in a store may hold any bytes: one written
  before names were checked, or the username of a failed login, which is recorded as the client sent it. A
  JSON body carries UTF-8 and nothing else.
  """

  @doc """
  `value` with each sequence that is not UTF-8 replaced by U+FFFD; what is not a binary (`nil`, for no name)
  as it is.

      iex> Malachi.Text.printable("billing")
      "billing"
      iex> Malachi.Text.printable(<<"a", 0xFF>>)
      "a\\uFFFD"
      iex> Malachi.Text.printable(nil)
      nil
  """
  @spec printable(binary()) :: String.t()
  @spec printable(other) :: other when other: term()
  def printable(value) when is_binary(value), do: String.replace_invalid(value)
  def printable(value), do: value
end
