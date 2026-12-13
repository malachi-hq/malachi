defmodule DistTlsExampleTest do
  # rel/dist_tls.conf.example, the distribution options file the README tells an operator to copy.
  use ExUnit.Case, async: true

  alias Malachi.Test.DistOptions

  @example Path.expand("../../rel/dist_tls.conf.example", __DIR__)

  test "the example verifies both ways over TLS 1.3 only" do
    {server, client} = options = @example |> File.read!() |> DistOptions.parse()
    DistOptions.assert_options(options)
    for side <- [server, client], key <- [:certfile, :keyfile, :cacertfile], do: assert(is_list(side[key]), "#{key}")
  end
end
