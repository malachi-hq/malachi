defmodule Malachi.Storage.Descriptors do
  @moduledoc """
  Tells an open that failed because the node ran out of file descriptors from one that says something about the
  file. The first is a passing state of the process (`:emfile`) or of the machine (`:enfile`): nothing was read or
  written, and the same open can succeed a moment later, so it is no reason to take a copy out of service.
  """

  @doc """
  Whether `reason` is an open refused for want of a descriptor, bare or inside the tag of the step that met it
  (`{:seal_marker_unsynced, :emfile}`).
  """
  @spec exhausted?(term()) :: boolean()
  def exhausted?(reason) when reason in [:emfile, :enfile], do: true
  def exhausted?({tag, reason}) when is_atom(tag), do: exhausted?(reason)
  def exhausted?(_reason), do: false
end
