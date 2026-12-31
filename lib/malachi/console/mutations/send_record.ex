defmodule Malachi.Console.Mutations.SendRecord do
  @moduledoc """
  `POST /api/v1/topics/:topic/records/send`, and its `dry_run`: stores one record in a topic (`Malachi.TopicSend`),
  under the contract of `Malachi.Console.Mutation`.

  The body is the record, its parts as a record is read (`GET /api/v1/records`), so one can be read and sent again:

      {"key": {"encoding": "utf8", "data": "order-1"},
       "value": {"encoding": "base64", "data": "AP8="},
       "headers": [{"name": {"encoding": "utf8", "data": "source"}, "value": {"encoding": "utf8", "data": "console"}}]}

  plus `expected` on the apply. `key` may be `null` (a record without one) and `headers` left out. A `value` of `null`
  would be a delete marker, which the log does not store, and is refused; so is the header `malachi-expires-at-ms`,
  which only the broker writes and which it would drop without a word. The body's own limit, 64 KiB, is the record's.

  ## Who may

  The `editor` role, and the topic's produce permission under the rules the wire protocol applies
  (`Malachi.Auth.Authorization.topic_access/3`). Without it the answer is the same `403` whether or not the topic
  exists. With authentication disabled it is `403` too, as for reading records: there is nobody to ask it of, nor to
  put in the audit log.

  ## What it says and what it keeps

  The dry run says the range the record would go to now, its sizes, and its effective lifetime: the lower of what its
  `malachi-ttl-ms` asks and what the topic's policy sets, as the broker will stamp it. `expected` is the topic's root
  range alone, which tells it from another one created under its name: a range that splits meanwhile changes nothing for
  whoever sends, and the record goes to the child that owns its key.

  An apply answers the record's cursor, which opens it in Records. When nobody can say whether it was stored, it is
  `503 errors.records.send_unknown` with `reason: "outcome_unknown"`, and nothing sends it again.

  ## The record is never written down

  Neither the audit log nor a log line says anything of a record but sizes and counts. A crash here would print it,
  since a stack trace carries arguments, so each step that holds it runs under `guarded/3`, which logs only what failed.
  """

  @behaviour Malachi.Console.Mutation

  alias Malachi.AdminCall
  alias Malachi.AuditLog
  alias Malachi.Auth.Authorization
  alias Malachi.Cluster.Policy
  alias Malachi.Console.Access
  alias Malachi.Console.Mutations.PolicyEffects
  alias Malachi.CrashReport
  alias Malachi.I18n
  alias Malachi.Log.Expiry
  alias Malachi.Log.Record
  alias Malachi.RecordScan.Events
  alias Malachi.TopicSend

  require Logger

  @impl true
  def name, do: "topics.records.send"

  @impl true
  def parse([topic], body), do: guarded(:parse, {:error, :internal_error}, fn -> parsed(topic, body) end)

  defp parsed(topic, body) do
    with [] <- Map.keys(body) -- ["key", "value", "headers"],
         :ok <- AdminCall.check_topic(topic),
         {:ok, key} <- optional_bytes(Map.get(body, "key"), "key"),
         {:ok, value} <- bytes(Map.get(body, "value"), "value"),
         {:ok, headers} <- headers(Map.get(body, "headers", [])) do
      {:ok, %{topic: topic, record: %Record{key: key, value: value, headers: headers}, username: nil, credential: %{}}}
    else
      [_unknown | _rest] -> {:error, :invalid_request}
      {:error, _reason} = error -> error
    end
  end

  defp optional_bytes(nil, _name), do: {:ok, nil}
  defp optional_bytes(bytes, name), do: bytes(bytes, name)

  defp bytes(%{"encoding" => "utf8", "data" => data} = bytes, _name) when is_binary(data) and map_size(bytes) == 2,
    do: {:ok, data}

  defp bytes(%{"encoding" => "base64", "data" => data} = bytes, name) when is_binary(data) and map_size(bytes) == 2 do
    with :error <- Base.decode64(data), do: invalid(name)
  end

  defp bytes(nil, name), do: {:error, {:records, {:missing_parameter, name}}}
  defp bytes(_other, name), do: invalid(name)

  defp headers(headers) when is_list(headers) do
    Enum.reduce_while(headers, {:ok, []}, fn header, {:ok, read} ->
      case header(header) do
        {:ok, header} -> {:cont, {:ok, [header | read]}}
        {:error, _reason} = error -> {:halt, error}
      end
    end)
    |> with_order()
  end

  defp headers(_not_a_list), do: invalid("headers")

  defp with_order({:ok, reversed}), do: {:ok, Enum.reverse(reversed)}
  defp with_order(error), do: error

  defp header(%{"name" => name, "value" => value} = header) when map_size(header) == 2 do
    stamp = Expiry.stamp_header()

    case {bytes(name, "headers"), bytes(value, "headers")} do
      {{:ok, ^stamp}, _value} -> {:error, {:records, {:unsupported_parameter, stamp}}}
      {{:ok, name}, {:ok, value}} -> {:ok, {name, value}}
      _invalid -> invalid("headers")
    end
  end

  defp header(_invalid), do: invalid("headers")

  defp invalid(name), do: {:error, {:records, {:invalid_parameter, name}}}

  @impl true
  def with_caller(request, subject), do: %{request | username: subject.username, credential: Access.credential(subject)}

  @impl true
  def authorize(%{topic: topic}, %{authenticated: true, username: username} = subject) when is_binary(username) do
    case Authorization.topic_access(subject, :produce, topic) do
      {:ok, true} -> :ok
      {:ok, false} -> {:error, {:send, :produce_forbidden}}
      {:error, :unavailable} -> {:error, :principal_unavailable}
    end
  end

  def authorize(_request, _anonymous), do: {:error, {:send, :produce_forbidden}}

  @impl true
  def plan(request), do: guarded(:plan, {:error, :internal_error}, fn -> planned(request) end)

  defp planned(%{topic: topic, record: record} = request) do
    with {:ok, route} <- topic |> TopicSend.inspect(record) |> refusal(topic),
         {:ok, ttl_ms} <- lifetime(record, route.policy) do
      %{range: %{id: {_topic, seq}}} = route
      sizes = sizes(record)

      {:ok,
       %{
         target: %{"topic" => topic},
         expected: %{"topic" => %{"root" => route.root}},
         plan: %{
           "state_machines" => [],
           "changes" => [],
           "segments_sealed" => [],
           "copies_fenced" => [],
           "cursors_moved" => [],
           "topics" => %{"count" => 1, "names" => [topic]},
           "records" => %{"count" => 0, "relation" => "eq"},
           "record" => Map.merge(%{"range" => seq, "ttl_ms" => ttl_ms}, Map.new(sizes, fn {k, v} -> {"#{k}", v} end))
         },
         command: route.root,
         audit: Map.put(audit_request(request), :range, seq)
       }}
    end
  end

  # The lifetime the broker will give it, counted from zero: the stamp it would write is then the lifetime itself.
  defp lifetime(record, policy) do
    with {:ok, default_ms} <- default_ttl(policy) do
      case Expiry.stamp([record], default_ms, 0) do
        {:ok, [stamped]} -> {:ok, Expiry.expires_at(stamped.headers)}
        {:error, :invalid_ttl} -> invalid(Expiry.ttl_header())
      end
    end
  end

  defp default_ttl(nil), do: {:ok, nil}

  defp default_ttl(name) do
    with {:ok, policies} <- PolicyEffects.policies(),
         do: {:ok, policies |> Map.get(name) |> Policy.effective_policy_only(:default_ttl_ms) |> elem(0)}
  end

  @impl true
  def apply(%{topic: topic, record: record, username: username} = request, plan, actor, audit_id) do
    guarded(:apply, {:error, {:send, {:unknown, :crashed}}}, fn ->
      # the console's clock, as a producer's is the producer's
      record = %{record | timestamp: System.system_time(:millisecond)}

      with {:ok, %{range: range, offset: offset}} <-
             username |> TopicSend.send(topic, plan.command, record) |> refusal(topic) do
        {_topic, seq} = range.id
        stored = Map.merge(request.credential, %{target: topic, range: seq, offset: offset, audit_id: audit_id})
        AuditLog.log_event(:record_sent, %{username: actor}, "send_record", :success, stored)

        {:ok,
         %{
           "topic" => topic,
           "range" => seq,
           "offset" => offset,
           "cursor" => Events.cursor(range, offset),
           "timestamp_ms" => record.timestamp
         }}
      end
    end)
  end

  @impl true
  def stale?(reason), do: reason == :topic_changed

  @impl true
  def audit_request(%{topic: topic, record: record}), do: Map.put(sizes(record), :target, topic)

  defp sizes(%Record{} = record) do
    %{
      key_bytes: record.key && byte_size(record.key),
      value_bytes: byte_size(record.value),
      headers: length(record.headers),
      headers_bytes:
        Enum.reduce(record.headers, 0, fn {name, value}, sum -> sum + byte_size(name) + byte_size(value) end)
    }
  end

  # What `Malachi.TopicSend` refuses with, as the reasons `Malachi.HTTP.Problem` knows.
  defp refusal({:ok, _found} = ok, _topic), do: ok
  defp refusal({:unknown, cause}, _topic), do: {:error, {:send, {:unknown, cause}}}
  defp refusal({:error, :no_such_topic}, topic), do: {:error, {:topic_not_found, topic}}
  defp refusal({:error, :topic_changed}, _topic), do: {:error, :topic_changed}
  defp refusal({:error, :invalid_ttl}, _topic), do: invalid(Expiry.ttl_header())
  defp refusal({:error, reason}, _topic), do: {:error, {:send, reason}}

  @doc false
  # Runs `fun`, and answers `crashed` when it raises, exits or throws, with a log line that says where and of what kind:
  # the terms of the failure may be the record's.
  @spec guarded(atom(), result, (-> result)) :: result when result: term()
  def guarded(step, crashed, fun) do
    fun.()
  catch
    _kind, reason ->
      error = inspect(CrashReport.reason({reason, __STACKTRACE__}))
      Logger.error(I18n.t(:console_mutation_crashed, mutation: name(), step: step, audit_id: nil, error: error))
      crashed
  end
end
