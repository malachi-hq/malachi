defmodule Malachi.Test.DistOptions do
  @moduledoc """
  What every distribution options file the repository ships or generates has to say about TLS: 1.3 only, so
  no renegotiation between nodes, and without the option OTP refuses beside it (`secure_renegotiate`, of
  TLS 1.2 and earlier), which would leave the nodes unable to connect.
  """

  import ExUnit.Assertions

  @doc "The `{server, client}` options of a file's text, an Erlang term."
  @spec parse(String.t()) :: {keyword(), keyword()}
  def parse(text) do
    {:ok, tokens, _line} = text |> String.to_charlist() |> :erl_scan.string()
    {:ok, conf} = :erl_parse.parse_term(tokens)
    {Keyword.fetch!(conf, :server), Keyword.fetch!(conf, :client)}
  end

  @doc "Asserts both sides verify the peer over TLS 1.3 only."
  @spec assert_options({keyword(), keyword()}) :: :ok
  def assert_options({server, client}) do
    for side <- [server, client] do
      assert side[:verify] == :verify_peer
      assert side[:versions] == [:"tlsv1.3"]
      refute Keyword.has_key?(side, :secure_renegotiate)
    end

    assert server[:fail_if_no_peer_cert] == true
    :ok
  end
end
