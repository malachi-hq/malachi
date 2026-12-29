defmodule Malachi.Storage.FileFormat do
  @moduledoc """
  Which of the two frame formats (`Malachi.Log.Frames`) a segment file holds.

  A file says so through the magic of its first frame, two bytes no CRC covers, and the magics of the two formats
  differ in one byte: rot there can make a file open as one of the other format. So a magic is taken at its word only
  while nothing contradicts it. When the first frame is not a valid one of the format it names, and its CRC verifies as
  a frame of the other, the magic is what rotted, and the file is of the other format with a damaged first frame.

  Nothing short of that CRC overrules the magic: a file of the other format, damaged or not, is still reported as one.
  """

  alias Malachi.Log.Frames
  alias Malachi.Storage.TailProof

  @doc """
  The format of the open file, or `nil` when its first bytes show none: an empty or blank file, or one whose first frame
  is damaged past recognizing.

  `expected`, when the caller knows what the file was registered as, saves the check: a magic that agrees with it is
  believed as it is.
  """
  @spec of(:file.io_device(), Frames.format() | nil) :: {:ok, Frames.format() | nil} | {:error, term()}
  def of(fd, expected \\ nil) do
    with {:ok, head} <- head(fd) do
      case Frames.detect(head) do
        named when named != nil and named == expected -> {:ok, named}
        named -> checked(fd, named)
      end
    end
  end

  @doc "`of/2` of the file at `path`. A file that is not there shows no format."
  @spec of_path(Path.t()) :: {:ok, Frames.format() | nil} | {:error, term()}
  def of_path(path) do
    case :file.open(path, [:read, :raw, :binary]) do
      {:ok, fd} ->
        try do
          of(fd)
        after
          :file.close(fd)
        end

      {:error, :enoent} ->
        {:ok, nil}

      {:error, _reason} = error ->
        error
    end
  end

  defp checked(fd, named) do
    with {:ok, size} <- size(fd) do
      if named != nil and match?({:ok, _frame}, TailProof.frame_at(fd, named, 0, size)),
        do: {:ok, named},
        else: {:ok, Enum.find(Frames.formats() -- [named], named, &TailProof.whole_frame?(fd, &1, 0, size))}
    end
  end

  defp size(fd) do
    with {:ok, info} <- :file.read_file_info(fd), do: {:ok, elem(info, 1)}
  end

  defp head(fd) do
    case :file.pread(fd, 0, 2) do
      {:ok, bytes} -> {:ok, bytes}
      :eof -> {:ok, <<>>}
      {:error, _reason} = error -> error
    end
  end
end
