defmodule Malachi.Console.PoliciesView do
  @moduledoc """
  Storage policies as JSON, read from `Malachi.Policies`. A policy's fields are an object keyed by the flat
  field name: a key left out inherits the global value, `null` turns that rule off, and 0 is a real budget.
  Defining, deleting and binding are mutations (`Malachi.Console.Mutation`).
  """

  alias Malachi.Cluster.Policy
  alias Malachi.Policies

  @doc "Every policy, by name."
  @spec list() :: {:ok, [map()]} | {:error, term()}
  def list do
    with {:ok, policies} <- Policies.list() do
      {:ok,
       policies
       |> Enum.sort_by(&elem(&1, 0))
       |> Enum.map(fn {name, policy} -> %{"name" => name, "fields" => fields(policy)} end)}
    end
  end

  @doc "The policy `topic` is under: what it is bound to, how that resolves, and every field in effect with its origin."
  @spec topic(String.t()) :: {:ok, map()} | {:error, term()}
  def topic(topic) do
    with {:ok, bound} <- Policies.topic_policy(topic) do
      {:ok,
       %{
         "topic" => bound.topic,
         "policy" => bound.policy,
         "resolution" => Atom.to_string(bound.resolution),
         "definition" => bound.definition && fields(bound.definition),
         "effective" =>
           for {field, value, origin} <- Policies.effective_pairs(bound) do
             %{"field" => field, "value" => value, "origin" => Atom.to_string(origin)}
           end,
         "unknown_groups" => bound.unknown_groups
       }}
    end
  end

  defp fields(policy), do: Map.new(Policy.to_pairs(policy))
end
