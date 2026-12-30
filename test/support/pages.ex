defmodule Malachi.Test.Pages do
  @moduledoc """
  What a consume page holds, for a test: one read in this node (`Malachi.ConsumeStreams.read_page/7`) or decoded from the
  wire alike, whether it carries batches as they are stored or one the server built.
  """

  alias Malachi.Log.Record
  alias Malachi.Wire

  @doc "The records a page brings its reader, with their raw positions."
  @spec records(map()) :: [{Wire.position(), Record.t()}]
  def records(page) do
    batches = Enum.map(page.batches, fn {base_offset, batch} -> {base_offset, IO.iodata_to_binary(batch)} end)
    {:ok, entries} = Wire.page_entries(%{page | batches: batches}, 64 * 1_048_576)
    Enum.map(entries, fn {position, record, false} -> {position, record} end)
  end

  @doc "The values of `records/1`, with their positions."
  @spec values(map()) :: [{Wire.position(), binary()}]
  def values(page), do: for({position, record} <- records(page), do: {position, record.value})
end
