defmodule Malachi.TLS.ServerOptionsTest do
  use ExUnit.Case, async: false

  alias Malachi.Test.CertFixtures
  alias Malachi.TLS.ServerOptions

  @moduletag :tmp_dir

  @keys [:tls_certfile, :tls_keyfile, :tls_cacertfile, :tls_versions]

  setup %{tmp_dir: dir} do
    previous = for key <- @keys, do: {key, Application.fetch_env(:malachi, key)}

    on_exit(fn ->
      for {key, value} <- previous do
        case value do
          {:ok, value} -> Application.put_env(:malachi, key, value)
          :error -> Application.delete_env(:malachi, key)
        end
      end
    end)

    CertFixtures.server_cert!(dir)
  end

  defp put(settings), do: for({key, value} <- settings, do: Application.put_env(:malachi, key, value))

  defp listens?(options) do
    with {:ok, socket} <- :ssl.listen(0, options), do: :ssl.close(socket)
  end

  for versions <- [[:"tlsv1.3", :"tlsv1.2"], [:"tlsv1.3"], [:"tlsv1.2"]] do
    test "a listener opens with #{inspect(versions)}, and offers no other version", ctx do
      put(tls_certfile: ctx.certfile, tls_keyfile: ctx.keyfile, tls_cacertfile: nil, tls_versions: unquote(versions))
      options = ServerOptions.listener()
      assert listens?(options) == :ok
      assert options[:versions] == unquote(versions)
    end
  end

  test "refuses renegotiation wherever TLS 1.2 is offered, and does not name it where it does not exist" do
    put(tls_versions: [:"tlsv1.3", :"tlsv1.2"])
    assert ServerOptions.listener()[:client_renegotiation] == false
    put(tls_versions: [:"tlsv1.3"])
    refute Keyword.has_key?(ServerOptions.listener(), :client_renegotiation)
  end

  test "paths are absolute, and a file not set is the development certificate", ctx do
    put(tls_certfile: "some/cert.pem", tls_keyfile: nil, tls_cacertfile: "ca.pem")
    options = ServerOptions.listener()
    assert options[:certfile] == Path.join(File.cwd!(), "some/cert.pem")
    assert options[:keyfile] == Path.join(File.cwd!(), "priv/cert/server.key")
    assert options[:cacertfile] == Path.join(File.cwd!(), "ca.pem")

    put(tls_certfile: ctx.certfile, tls_cacertfile: nil)
    assert ServerOptions.listener()[:certfile] == ctx.certfile
    refute Keyword.has_key?(ServerOptions.listener(), :cacertfile)
  end

  test "says nothing of client certificates, which only the client protocol asks for" do
    for key <- [:verify, :fail_if_no_peer_cert], do: refute(Keyword.has_key?(ServerOptions.listener(), key))
  end
end
