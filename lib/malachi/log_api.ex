defmodule Malachi.LogApi do
  @moduledoc """
  Creating a topic over a `Malachi.BrokerServer`, as the `create_topic` key (`Malachi.Wire` 1) does it.

  A client never chooses a topic's keyspace size: it is internal, and it is what lets a topic's ranges split
  as it grows. Writing and reading go through the stream keys (`Malachi.ProducerStreams`,
  `Malachi.ConsumeStreams`).
  """

  alias Malachi.BrokerServer
  alias Malachi.Metadata

  # Keyspace size 2^8 = 256, leaving room for the topic's range to split as it grows. The client
  # does not choose this (no "partition count" leaks to it).
  @default_keyspace_bits 8

  # A topic's name starts the name of every segment directory (`Malachi.Storage.Layout`), which a file system
  # caps at 255 bytes: what is left is for the range and the segment numbers after it.
  @max_topic_bytes 200

  @doc """
  Creates `topic`. The client does not specify partitions: the keyspace is internal. A topic that exists is
  `{:error, :already_exists}`, whatever the length of its name. A new one over #{@max_topic_bytes} bytes is
  `{:error, :invalid_topic_name}`, as one outside the control plane's allowlist
  (`Malachi.Metadata.valid_topic_name?/1`) is, or `{:error, :metadata_unavailable}` while this node cannot
  tell whether it exists. The length is checked here rather than in the control plane, whose rule every
  replica replays over the topics that already exist.
  """
  @spec create_topic(GenServer.server(), Metadata.topic_name()) :: :ok | {:error, term()}
  def create_topic(server, topic) when is_binary(topic) and byte_size(topic) > @max_topic_bytes do
    case BrokerServer.topic_policy_name(server, topic) do
      {:ok, _policy} -> {:error, :already_exists}
      {:error, :no_such_topic} -> {:error, :invalid_topic_name}
      {:error, _reason} = error -> error
    end
  end

  def create_topic(server, topic) do
    case BrokerServer.create_topic(server, topic, @default_keyspace_bits) do
      {:ok, _root_id} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end
end
