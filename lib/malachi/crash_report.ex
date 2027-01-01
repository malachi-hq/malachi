defmodule Malachi.CrashReport do
  @moduledoc """
  What the crash of a process that holds producers' records may say in a log: where it failed and what it was asked,
  never with what. A record's bytes belong to whoever may read its topic, and a log is read by whoever runs the node.

  The processes a record passes through (`Malachi.BrokerServer`, `Malachi.Cluster.ReplicationServer`) give their crash
  report to `format_status/1`, which OTP asks before it logs one and before `:sys.get_status/1` answers. What is left
  of each part:

    * the last message, its name, such as `:stream_produce`;
    * the state, the name of each field with a scalar's value or a collection's size;
    * the reason, its kind;
    * the events `:sys` was tracing, nothing.

  The stack trace of the crash is not in what OTP asks a server to format, and a call no clause matched is in it with
  its arguments. `translate/4` is the `Logger` translator that replaces them by how many there were, for **every**
  `GenServer` of the node (`install/0`, called as the application starts): nobody's arguments are worth a password or a
  customer's record in a log.
  """

  @withheld "details withheld, since they may hold records"

  @doc "The crash status OTP hands a `format_status/1` callback, without what may hold a record."
  @spec format_status(:gen_server.format_status()) :: :gen_server.format_status()
  def format_status(status) do
    Map.new(status, fn
      {:message, message} -> {:message, name(message)}
      {:state, state} -> {:state, outline(state)}
      {:reason, reason} -> {:reason, reason(reason)}
      {:log, _events} -> {:log, []}
      other -> other
    end)
  end

  @doc "Puts `translate/4` before the translator `Logger` ships with."
  @spec install() :: :ok
  def install, do: Logger.add_translator({__MODULE__, :translate})

  @doc "`Logger.Translator.translate/4` of a `GenServer`'s crash with its calls' arguments counted; anything else is not its."
  @spec translate(Logger.level(), Logger.level(), :report | :format, term()) ::
          {:ok, IO.chardata()} | {:ok, IO.chardata(), keyword()} | :skip | :none
  def translate(
        min_level,
        level,
        :report,
        {:logger, %{label: {:gen_server, :terminate}, reason: {reason, stack}} = report}
      )
      when is_list(stack) do
    report = %{report | reason: {reason, Enum.map(stack, &frame/1)}}
    Logger.Translator.translate(min_level, level, :report, {:logger, report})
  end

  def translate(_min_level, _level, _kind, _message), do: :none

  @doc """
  An exit reason without the terms it carries, for a log:

      iex> Malachi.CrashReport.reason({{:badmatch, "a value"}, [{Mod, :fun, ["a value", 1], [line: 3]}]})
      {:badmatch, [{Mod, :fun, 2, [line: 3]}]}

      iex> Malachi.CrashReport.reason({:timeout, {GenServer, :call, [self(), {:produce, "a value"}, 5_000]}})
      {:timeout, {GenServer, :call, 3}}

      iex> Malachi.CrashReport.reason({:nodedown, :node@host})
      {:nodedown, :node@host}
  """
  @spec reason(term()) :: term()
  def reason({:nodedown, node}) when is_atom(node), do: {:nodedown, node}
  def reason({reason, [_ | _] = stack}), do: {reason(reason), Enum.map(stack, &frame/1)}

  def reason({reason, {module, fun, args}}) when is_atom(module) and is_atom(fun),
    do: {reason(reason), call(module, fun, args)}

  def reason(%module{__exception__: true}), do: %RuntimeError{message: "#{inspect(module)} (#{@withheld})"}
  def reason(reason), do: name(reason)

  defp frame({module, fun, args, location}) when is_list(args), do: {module, fun, length(args), location(location)}
  defp frame({module, fun, arity, location}) when is_integer(arity), do: {module, fun, arity, location(location)}
  defp frame(_unknown), do: :withheld

  # The rest of a location (`error_info`) may quote the arguments.
  defp location(location) when is_list(location), do: Keyword.take(location, [:file, :line])
  defp location(_unknown), do: []

  defp call(module, fun, args) when is_list(args), do: {module, fun, length(args)}
  defp call(module, fun, _arity), do: {module, fun, :withheld}

  # What a message or a reason is called: an atom, or the atom a tuple starts with, under the envelope of a call.
  defp name({:"$gen_call", from, request}), do: {:"$gen_call", from, name(request)}
  defp name({:"$gen_cast", request}), do: {:"$gen_cast", name(request)}
  defp name(name) when is_atom(name), do: name
  defp name(tuple) when is_tuple(tuple) and tuple_size(tuple) > 0 and is_atom(elem(tuple, 0)), do: elem(tuple, 0)
  defp name(_other), do: :withheld

  defp outline(%_struct{} = state), do: state |> Map.from_struct() |> outline()
  defp outline(state) when is_map(state), do: Map.new(state, fn {field, value} -> {field_name(field), size(value)} end)
  defp outline(state), do: size(state)

  defp field_name(field) when is_atom(field), do: field
  defp field_name(_other), do: :withheld

  defp size(value) when is_atom(value) or is_number(value) or is_pid(value) or is_reference(value), do: value
  defp size(value) when is_binary(value), do: {:bytes, byte_size(value)}
  defp size(value) when is_map(value), do: {:map, map_size(value)}
  defp size(value) when is_tuple(value), do: {:tuple, tuple_size(value)}
  defp size([_ | _] = list), do: if(List.improper?(list), do: :list, else: {:list, length(list)})
  defp size([]), do: {:list, 0}
  defp size(_other), do: :withheld
end
