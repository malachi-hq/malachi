defmodule Malachi.Test.ApiContract do
  @moduledoc """
  Holds what the console answers against `docs/api/openapi.json`. `Malachi.Test.AccessHelper.call/5` passes every
  answer of the console endpoint through `check!/4`, so any test that asks the API something, whatever it is about,
  fails when the answer is not the documented one.

  A schema that lists an object's properties is read as listing all of them: a member the document does not name
  fails too. Clients are told no such thing, so a release may add one, with its line in the document.
  """

  import ExUnit.Assertions, only: [flunk: 1]

  @path Path.expand("../../docs/api/openapi.json", __DIR__)
  @external_resource @path
  @document @path |> File.read!() |> Jason.decode!()

  @doc "The whole document."
  @spec document() :: map()
  def document, do: @document

  @doc "Every operation as `{method, path, operation}`, the method in upper case."
  @spec operations() :: [{String.t(), String.t(), map()}]
  def operations, do: for({path, item} <- @document["paths"], {verb, op} <- item, do: {String.upcase(verb), path, op})

  @doc """
  Fails the test unless `response` to `method` `target` is one its operation documents, status, content type and
  body. A path the document does not cover is let through: a route that is served and not documented fails in
  `Malachi.Console.ApiContractTest`.
  """
  @spec check!(String.t(), String.t(), map(), term()) :: :ok
  def check!(method, target, %{status: status} = response, json) do
    path = target |> String.split("?") |> hd()

    case operation(method, path) do
      nil ->
        :ok

      {template, op} ->
        check_documented!({method, template, status}, op["responses"][to_string(status)], response, json)
    end
  end

  defp check_documented!(call, nil, _response, json), do: flunk("#{describe(call)} is not documented: #{inspect(json)}")

  defp check_documented!(call, documented, response, json) do
    case resolve(documented)["content"] do
      nil ->
        :ok

      content ->
        type = response |> content_type() |> String.split(";") |> hd()
        media = content[type] || flunk("#{describe(call)} is #{type}, documented as #{inspect(Map.keys(content))}")
        if type =~ "json", do: validate!(media["schema"], json, describe(call))
        :ok
    end
  end

  @doc "Fails the test unless `value` is valid against the component schema `name`, such as the payload of a stream's event."
  @spec valid!(String.t(), term()) :: :ok
  def valid!(name, value), do: validate!(%{"$ref" => "#/components/schemas/" <> name}, value, name)

  @doc "Fails the test unless `data` is what the event stream of `GET path` documents for the event `type`."
  @spec check_event!(String.t(), String.t(), term()) :: :ok
  def check_event!(path, type, data) do
    events = @document["paths"][path]["get"]["responses"]["200"]["content"]["text/event-stream"]["x-events"]
    schema = events[type] || flunk("the event #{inspect(type)} of #{path} is not documented: #{inspect(data)}")
    validate!(schema, data, "the event #{type} of #{path}")
  end

  @doc "Whether `value`, as JSON, is valid against the component schema `name`."
  @spec valid?(String.t(), term()) :: boolean()
  def valid?(name, value), do: match?({:ok, _value}, run(%{"$ref" => "#/components/schemas/" <> name}, value))

  defp validate!(schema, value, what) do
    case run(schema, value) do
      {:ok, _value} ->
        :ok

      {:error, error} ->
        flunk("#{what} does not match docs/api/openapi.json:\n#{inspect(JSV.normalize_error(error), pretty: true)}")
    end
  end

  # The value goes through JSON first: what is checked is what a client reads.
  defp run(schema, value), do: value |> Jason.encode!() |> Jason.decode!() |> JSV.validate(root(schema), cast: false)

  # Building a validator costs far more than using it, so each schema's is kept.
  defp root(schema) do
    key = {__MODULE__, schema}

    with nil <- :persistent_term.get(key, nil) do
      defs = Map.new(@document["components"]["schemas"], fn {name, body} -> {name, close(body)} end)

      root =
        schema
        |> close()
        |> Map.merge(%{"$schema" => "https://json-schema.org/draft/2020-12/schema", "$defs" => defs})
        |> JSV.build!(formats: true)

      :persistent_term.put(key, root)
      root
    end
  end

  defp close(%{"$ref" => "#/components/schemas/" <> name} = schema), do: %{schema | "$ref" => "#/$defs/" <> name}

  # OpenAPI's own formats say how a client holds the value, which JSON Schema knows nothing of.
  defp close(%{"format" => format} = schema) when format in ~w(int64 password),
    do: schema |> Map.delete("format") |> close()

  defp close(%{} = schema) do
    schema = Map.new(schema, fn {key, value} -> {key, close(value)} end)
    if is_map(schema["properties"]), do: Map.put_new(schema, "additionalProperties", false), else: schema
  end

  defp close(list) when is_list(list), do: Enum.map(list, &close/1)
  defp close(value), do: value

  defp resolve(%{"$ref" => "#/components/responses/" <> name}), do: @document["components"]["responses"][name]
  defp resolve(response), do: response

  defp operation(method, path) do
    segments = String.split(path, "/")

    Enum.find_value(@document["paths"], fn {template, item} ->
      op = item[String.downcase(method)]
      if op && matches?(String.split(template, "/"), segments), do: {template, op}
    end)
  end

  defp matches?(["{" <> _param | template], [_segment | path]), do: matches?(template, path)
  defp matches?([segment | template], [segment | path]), do: matches?(template, path)
  defp matches?(template, path), do: template == [] and path == []

  defp content_type(%{headers: headers}) do
    Enum.find_value(headers, "", fn {name, value} -> if String.downcase(name) == "content-type", do: value end)
  end

  defp describe({method, template, status}), do: "#{method} #{template} answering #{status}"
end
