defmodule Malachi.Log.Manifest do
  @moduledoc """
  What a sealed segment file holds, written once when it seals: `<id>.manifest`, beside its data file.

      <<"MLMF", manifest_version::8, format::8, record_count::64, logical_bytes::64, logical_hash::32,
        stored_bytes::64, crc32::32>>

    * `format` - how the records are framed (`t:Malachi.Log.Frames.format/0`).
    * `record_count`, `logical_bytes`, `logical_hash` - the logical numbers every replica comparison uses
      (`c:Malachi.Storage.SegmentStore.logical_bytes/1`), so a sealed file answers them without a scan.
    * `stored_bytes` - the size of the data file when the manifest was written.
    * `crc32` - `:erlang.crc32/1` of every byte before it.

  ## When it is believed

  A manifest describes a file that should never change again, and it is believed only while that is
  visibly true: the data file's size must still be `stored_bytes` (`trusted/2`). A file cut short after it
  sealed (a truncation, a lost tail) no longer matches, so its numbers come from a scan instead, and the
  copy is seen as short rather than vouched for by a description of what it used to hold. The scrub goes
  further and always scans, then compares: a manifest that disagrees with its file is reported as damage
  (`:bad_manifest`) and rewritten locally, like a damaged index, because it is derived from the file.

  A missing manifest is not damage: a file sealed before manifests existed, or one whose manifest was lost,
  is scanned, and the scrub writes it again.

  ## Versions

  Version 1 is the layout above. Version 2 describes a file that holds damaged frames a seal declared lost
  (`Malachi.Log.Holes`), and only such a file.

      <<"MLMF", 2::8, format::8, record_count::64, logical_bytes::64, logical_hash::32, stored_bytes::64,
        base_offset::64, segment_length::16, segment::binary, hole_count::16, holes::binary, crc32::32>>

    * `record_count`, `logical_bytes`, `logical_hash` - the readable frames only;
    * `base_offset` - the first offset of this file;
    * `segment` - the name of the segment's directory (`Malachi.Storage.Layout`), so a manifest copied or
      moved beside another segment's file never describes it (`describes?/3`);
    * `holes` - `hole_count` entries of `<<from::64, count::64, bound::8, resume::64>>`: the lost stretch, `0`
      for an exact count and `1` for a ceiling, and the byte position the next readable frame starts at (the
      file's size when nothing readable follows). A stretch that runs across two files of one log is split
      between their manifests.

  Version 3 is version 1 with what the records say about expiry (`t:Malachi.Log.Expiry.tally/0`), and it is what
  a file with nothing lost is written as:

      <<"MLMF", 3::8, format::8, record_count::64, logical_bytes::64, logical_hash::32, stored_bytes::64,
        stamped::64, max_expiry::64, crc32::32>>

    * `stamped` - how many records carry an expiry stamp;
    * `max_expiry` - the latest of those stamps, `0` when there is none.

  Versions 1 and 2 say nothing about expiry, which reads as `:unknown` and never as "no stamp": an older release
  writes version 1 over stamped records it knows nothing of. A release that knows only versions 1 and 2 takes a
  version 3 manifest for a damaged one and scans the file, and its scrub writes version 1 in its place.

  Each version is its own layout, read beside the others, and the next one takes the next number (re-blocking
  would add a generation). An unknown version is refused as `:bad_manifest` rather than guessed at.
  """

  alias Malachi.Log.Expiry
  alias Malachi.Storage.Directory

  @magic "MLMF"
  @format_codes [record: 0, batch: 1]
  @bound_codes [exact: 0, upper_bound: 1]

  @enforce_keys [:format, :record_count, :logical_bytes, :logical_hash, :stored_bytes]
  defstruct @enforce_keys ++ [holes: [], segment: nil, base_offset: nil, expiry: :unknown]

  @typedoc "A lost stretch of this file, and the byte position reading resumes at past it."
  @type hole :: {non_neg_integer(), pos_integer(), Malachi.Log.Holes.bound(), non_neg_integer()}

  @type t :: %__MODULE__{
          format: Malachi.Log.Frames.format(),
          record_count: non_neg_integer(),
          logical_bytes: non_neg_integer(),
          logical_hash: non_neg_integer(),
          stored_bytes: non_neg_integer(),
          holes: [hole()],
          segment: String.t() | nil,
          base_offset: non_neg_integer() | nil,
          expiry: Expiry.tally()
        }

  @doc """
  The manifest's bytes: version 2 when it declares a hole, which needs `segment` and `base_offset` and carries no
  expiry; otherwise version 3, or version 1 when the expiry is not known.
  """
  @spec encode(t()) :: binary()
  def encode(%__MODULE__{holes: [], expiry: :unknown} = manifest), do: sealed(<<common(manifest, 1)::binary>>)

  def encode(%__MODULE__{holes: [], expiry: {stamped, max_expiry}} = manifest),
    do: sealed(<<common(manifest, 3)::binary, stamped::64, max_expiry || 0::64>>)

  def encode(%__MODULE__{segment: segment, base_offset: base_offset, holes: holes} = manifest)
      when is_binary(segment) and is_integer(base_offset) do
    entries =
      for {from, count, bound, resume} <- holes,
          into: <<>>,
          do: <<from::64, count::64, bound_code(bound)::8, resume::64>>

    sealed(
      <<common(manifest, 2)::binary, base_offset::64, byte_size(segment)::16, segment::binary, length(holes)::16,
        entries::binary>>
    )
  end

  defp common(manifest, version) do
    <<@magic::binary, version::8, Keyword.fetch!(@format_codes, manifest.format)::8, manifest.record_count::64,
      manifest.logical_bytes::64, manifest.logical_hash::32, manifest.stored_bytes::64>>
  end

  defp sealed(body), do: <<body::binary, :erlang.crc32(body)::32>>

  defp bound_code(bound), do: Keyword.fetch!(@bound_codes, bound)

  @doc "A manifest read back from its bytes, of any version, or `{:error, :bad_manifest}` for anything else."
  @spec decode(binary()) :: {:ok, t()} | {:error, :bad_manifest}
  def decode(binary) when byte_size(binary) > 4 do
    body = binary_part(binary, 0, byte_size(binary) - 4)
    <<crc::32>> = binary_part(binary, byte_size(binary), -4)

    with true <- :erlang.crc32(body) == crc,
         {:ok, manifest} <- decode_body(body) do
      {:ok, manifest}
    else
      _bad -> {:error, :bad_manifest}
    end
  end

  def decode(_binary), do: {:error, :bad_manifest}

  defp decode_body(<<@magic, 1::8, code::8, records::64, logical::64, hash::32, stored::64>>),
    do: with_format(code, base(records, logical, hash, stored))

  defp decode_body(
         <<@magic, 2::8, code::8, records::64, logical::64, hash::32, stored::64, base_offset::64, length::16,
           segment::binary-size(length), count::16, entries::binary>>
       )
       when count > 0 and byte_size(entries) == count * 25 do
    with {:ok, holes} <- decode_holes(entries, []) do
      with_format(code, %{
        base(records, logical, hash, stored)
        | holes: holes,
          segment: segment,
          base_offset: base_offset
      })
    end
  end

  defp decode_body(
         <<@magic, 3::8, code::8, records::64, logical::64, hash::32, stored::64, stamped::64, max_expiry::64>>
       ) do
    expiry = if stamped == 0 and max_expiry == 0, do: Expiry.empty(), else: {stamped, max_expiry}

    if Expiry.tally?(expiry, records),
      do: with_format(code, %{base(records, logical, hash, stored) | expiry: expiry}),
      else: :error
  end

  defp decode_body(_body), do: :error

  defp base(records, logical, hash, stored) do
    %__MODULE__{
      format: nil,
      record_count: records,
      logical_bytes: logical,
      logical_hash: hash,
      stored_bytes: stored
    }
  end

  defp with_format(code, manifest) do
    case Enum.find(@format_codes, fn {_format, value} -> value == code end) do
      {format, _code} -> {:ok, %{manifest | format: format}}
      nil -> :error
    end
  end

  defp decode_holes(<<>>, holes), do: {:ok, Enum.reverse(holes)}

  defp decode_holes(<<from::64, count::64, code::8, resume::64, rest::binary>>, holes) do
    case Enum.find(@bound_codes, fn {_bound, value} -> value == code end) do
      {bound, _code} -> decode_holes(rest, [{from, count, bound, resume} | holes])
      nil -> :error
    end
  end

  @doc """
  Whether `manifest` is the one of the file at `base_offset` in the segment directory named `segment`. One
  with no hole names neither, and describes any file whose size it matches (`trusted/2`); a version 2
  one describes only the file it names, so one that strayed beside another segment's file never declares that
  file's holes.
  """
  @spec describes?(t(), String.t(), non_neg_integer()) :: boolean()
  def describes?(%__MODULE__{holes: []}, _segment, _base_offset), do: true

  def describes?(%__MODULE__{segment: segment, base_offset: base_offset}, segment, base_offset), do: true
  def describes?(%__MODULE__{}, _segment, _base_offset), do: false

  @doc """
  Writes `manifest` to `path` durably: the content fsynced, then the directory, so the entry that makes it
  exist survives a power failure too.
  """
  @spec write(Path.t(), t()) :: :ok | {:error, term()}
  def write(path, %__MODULE__{} = manifest) do
    with :ok <- File.write(path, encode(manifest), [:sync]) do
      Directory.sync(Path.dirname(path))
    end
  end

  @doc "The manifest at `path`: `{:error, :enoent}` when there is none, `{:error, :bad_manifest}` when it is not one."
  @spec read(Path.t()) :: {:ok, t()} | {:error, :enoent | :bad_manifest | File.posix()}
  def read(path) do
    with {:ok, binary} <- File.read(path), do: decode(binary)
  end

  @doc """
  The manifest at `manifest_path`, when it still describes the data file at `log_path`: same size as when it
  was written. `:untrusted` when it is missing, damaged, or the file has changed size since, and the error when it
  could not be opened for want of a file descriptor, which says nothing about it.
  """
  @spec trusted(Path.t(), Path.t()) :: {:ok, t()} | :untrusted | {:error, :emfile | :enfile}
  def trusted(manifest_path, log_path) do
    with {:ok, %__MODULE__{stored_bytes: stored} = manifest} <- read(manifest_path),
         {:ok, %{size: ^stored}} <- File.stat(log_path) do
      {:ok, manifest}
    else
      {:error, reason} when reason in [:emfile, :enfile] -> {:error, reason}
      _missing_damaged_or_changed -> :untrusted
    end
  end
end
