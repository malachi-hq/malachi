defmodule Malachi.Test.SecretCases do
  @moduledoc """
  What a secret given by a variable or by the file its `_FILE` names comes to, case by case. Two readers hold to it:
  `Malachi.Config.fetch_secret/3` for the node's secrets, and `rel/env.sh.eex` for the distribution cookie, which a
  shell reads before the VM starts. One table, so the two cannot drift apart.
  """

  @secret "c0ffeec0ffeec0ffeec0ffeec0ffee"

  @type case_ :: %{
          name: String.t(),
          value: String.t() | nil,
          file: binary() | :absent | :missing | :blank | :directory,
          expect: {:ok, String.t() | nil} | {:error, String.t()}
        }

  @doc """
  The cases. `file` is what the file holds, or `:absent` (no `_FILE` variable), `:blank` (set to nothing),
  `:missing` (it names no file) or `:directory`. An expected error is a part of the message.
  """
  @spec all() :: [case_()]
  def all do
    [
      %{name: "neither", value: nil, file: :absent, expect: {:ok, nil}},
      %{name: "the variable alone", value: @secret, file: :absent, expect: {:ok, @secret}},
      %{name: "the variable with a blank _FILE", value: @secret, file: :blank, expect: {:ok, @secret}},
      %{name: "a file", value: nil, file: @secret, expect: {:ok, @secret}},
      %{name: "a file with a line feed at the end", value: nil, file: @secret <> "\n", expect: {:ok, @secret}},
      %{name: "a file with a CRLF at the end", value: nil, file: @secret <> "\r\n", expect: {:ok, @secret}},
      %{name: "a file with blank lines at the end", value: nil, file: @secret <> "\n\n", expect: {:ok, @secret}},
      %{name: "a file, with the variable blank", value: "", file: @secret, expect: {:ok, @secret}},
      %{name: "both", value: @secret, file: @secret, expect: {:error, "are set: keep one of them"}},
      %{name: "a file that is not there", value: nil, file: :missing, expect: {:error, "cannot be read"}},
      %{name: "a directory", value: nil, file: :directory, expect: {:error, "cannot be read"}},
      %{name: "an empty file", value: nil, file: "", expect: {:error, "is empty"}},
      %{name: "a file of blanks", value: nil, file: " \t\n", expect: {:error, "is empty"}}
    ]
  end

  @doc "The case of that name."
  @spec named(String.t()) :: case_()
  def named(name), do: Enum.find(all(), &(&1.name == name))

  @doc "The environment of a case, `[{name, value}]`, with its file made under `dir`."
  @spec env(case_(), String.t(), Path.t()) :: [{String.t(), String.t()}]
  def env(%{value: value, file: file}, var, dir) do
    path = Path.join(dir, "secret")

    make(file, path)

    file_env =
      case file do
        :absent -> []
        :blank -> [{var <> "_FILE", ""}]
        _file -> [{var <> "_FILE", path}]
      end

    if(value, do: [{var, value}], else: []) ++ file_env
  end

  defp make(:directory, path), do: File.mkdir_p!(path)
  defp make(contents, path) when is_binary(contents), do: File.write!(path, contents)
  defp make(_none, _path), do: :ok
end
