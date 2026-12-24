defmodule Malachi.Auth.SessionRevokeRaceTest do
  @moduledoc """
  A session revoked while a request validates it stays revoked. The validation reads the session and then
  records activity on it, so a record that inserted the row would bring the session back.
  """
  use ExUnit.Case, async: false

  alias Malachi.Auth.SessionManager

  @sessions :malachi_sessions
  @ip "10.0.0.1"

  defp session do
    {:ok, token} = SessionManager.create_session("race_#{System.unique_integer([:positive])}", [:consume], @ip)
    on_exit(fn -> :ets.delete(@sessions, token) end)
    token
  end

  test "recording activity does not bring back a session revoked after it was read" do
    token = session()
    {:valid, read_before} = SessionManager.classify_session(token, @ip)
    :ok = SessionManager.revoke_session(token)

    assert SessionManager.touch(token, read_before) == {:error, :invalid_session}
    assert :ets.lookup(@sessions, token) == []
    assert {:error, :invalid_session} = SessionManager.validate_session(token, @ip)
  end

  test "recording activity on a live session moves last_activity and nothing else" do
    token = session()
    [{^token, stored}] = :ets.lookup(@sessions, token)
    idle = %{stored | last_activity: stored.last_activity - 100}
    :ets.insert(@sessions, {token, idle})

    assert {:ok, ^idle} = SessionManager.validate_session(token, @ip)

    assert [{^token, touched}] = :ets.lookup(@sessions, token)
    assert touched.last_activity >= stored.last_activity
    assert %{touched | last_activity: 0} == %{stored | last_activity: 0}
  end

  test "no concurrent validation outlives the revocation" do
    for _round <- 1..200 do
      token = session()
      validators = for _ <- 1..4, do: Task.async(fn -> SessionManager.validate_session(token, @ip) end)
      :ok = SessionManager.revoke_session(token)

      for answer <- Task.await_many(validators),
          do: assert(match?({:ok, _}, answer) or answer == {:error, :invalid_session})

      assert :ets.lookup(@sessions, token) == []
    end
  end
end
