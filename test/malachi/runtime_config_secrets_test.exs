defmodule Malachi.RuntimeConfigSecretsTest do
  # Every secret a node takes from its environment can come from a file instead. config/runtime.exs is evaluated for
  # real, as a production node evaluates it: the environment is process-global, so this module is not async.
  use ExUnit.Case, async: false

  @moduletag :tmp_dir

  @runtime Path.expand("../../config/runtime.exs", __DIR__)
  @secrets ~w(MALACHI_ADMIN_PASS MALACHI_PRODUCER_PASS MALACHI_CONSUMER_PASS MALACHI_APP_PASS MALACHI_DEFAULT_USERS
              MALACHI_CLUSTER_GOSSIP_SECRET)
  @vars @secrets ++ Enum.map(@secrets, &(&1 <> "_FILE")) ++ ["MALACHI_CONFIG_ENV", "MALACHI_DISABLE_DEFAULT_USERS"]

  setup do
    previous = for var <- @vars, do: {var, System.get_env(var)}
    for var <- @vars, do: System.delete_env(var)

    on_exit(fn ->
      for {var, value} <- previous, do: if(value, do: System.put_env(var, value), else: System.delete_env(var))
    end)
  end

  defp read, do: Config.Reader.read!(@runtime, env: :prod, target: :host)[:malachi]

  defp put_file(dir, var, contents) do
    path = Path.join(dir, String.downcase(var))
    File.write!(path, contents)
    System.put_env(var <> "_FILE", path)
    path
  end

  test "the four passwords and the gossip secret come from their files", %{tmp_dir: dir} do
    for var <- @secrets -- ["MALACHI_DEFAULT_USERS"], do: put_file(dir, var, "from-#{var}\n")

    config = read()

    assert config[:default_users] == [
             {"admin", "from-MALACHI_ADMIN_PASS", [:admin], nil},
             {"producer", "from-MALACHI_PRODUCER_PASS", [:produce], nil},
             {"consumer", "from-MALACHI_CONSUMER_PASS", [:consume], nil},
             {"app", "from-MALACHI_APP_PASS", [:produce, :consume], nil}
           ]

    refute config[:generate_admin]
    assert config[:cluster_topology].gossip_secret == "from-MALACHI_CLUSTER_GOSSIP_SECRET"
  end

  test "the list of users comes from its file", %{tmp_dir: dir} do
    put_file(dir, "MALACHI_DEFAULT_USERS", "ops:secret::viewer\n")
    assert read()[:default_users] == [{"ops", "secret", [], :viewer}]
  end

  test "with neither form, nothing is set and the admin is generated" do
    config = read()
    assert config[:default_users] == []
    assert config[:generate_admin]
    assert config[:cluster_topology].gossip_secret == nil
  end

  test "a file that is not there, or both forms, stops the node rather than generating a password", %{tmp_dir: dir} do
    for var <- @secrets do
      path = put_file(dir, var, "x")
      File.rm!(path)
      assert_raise RuntimeError, ~r/#{var}_FILE names \(#{Regex.escape(path)}\) cannot be read/, &read/0

      File.write!(path, "x")
      System.put_env(var, "y")
      assert_raise RuntimeError, ~r/both #{var} and #{var}_FILE are set/, &read/0

      System.delete_env(var)
      System.delete_env(var <> "_FILE")
    end
  end
end
