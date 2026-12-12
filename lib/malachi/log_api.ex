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

  # A file system's own limit: no topic over it can have a segment directory, so none holds a record.
  @max_component_bytes 255

  # A keyspace size the control plane never creates a topic with (`Malachi.Keyspace.size_for_bits/1`), and
  # looks at only after whether the topic exists: the command that carries it tells the two apart.
  @no_keyspace_bits 0

  @doc """
  Creates `topic`. The client does not specify partitions: the keyspace is internal. A topic that exists is
  `{:error, :already_exists}`. A new one over #{@max_topic_bytes} bytes is
  `{:error, :invalid_topic_name}`, as one outside the control plane's allowlist
  (`Malachi.Metadata.valid_topic_name?/1`) is. The length is checked here rather than in the control plane,
  whose rule every replica replays over the topics that already exist; whether the topic exists is still the
  control plane's answer, as for any other name, and not this node's cache of it, which can trail. A name
  over #{@max_component_bytes} bytes is `{:error, :invalid_topic_name}` without asking: no topic under one
  can hold a record, and the name is not written to the log of every replica to be refused there.
  """
  @spec create_topic(GenServer.server(), Metadata.topic_name()) :: :ok | {:error, term()}
  def create_topic(_server, topic) when is_binary(topic) and byte_size(topic) > @max_component_bytes,
    do: {:error, :invalid_topic_name}

  def create_topic(server, topic) when is_binary(topic) and byte_size(topic) > @max_topic_bytes do
    case BrokerServer.create_topic(server, topic, @no_keyspace_bits) do
      {:error, :invalid_keyspace_bits} -> {:error, :invalid_topic_name}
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
