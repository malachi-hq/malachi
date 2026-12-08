defmodule Malachi.Dashboard.LoginGuardTest do
  use ExUnit.Case, async: true

  alias Malachi.Dashboard.LoginGuard

  doctest LoginGuard

  describe "check_headers/1" do
    test "takes JSON with any parameters and letter case, from a browser on the same origin or none" do
      for type <- ["application/json", "APPLICATION/JSON", " application/json ; charset=utf-8"],
          site <- [nil, "same-origin", "none", "Same-Origin"] do
        headers = %{"content-type" => type}
        headers = if site, do: Map.put(headers, "sec-fetch-site", site), else: headers
        assert LoginGuard.check_headers(headers) == :ok, inspect(headers)
      end
    end

    test "refuses every type a cross-site form can send, and a missing or look-alike type" do
      for type <-
            ["text/plain", "application/x-www-form-urlencoded", "multipart/form-data; boundary=x"] ++
              ["application/jsonp", "application/json-seq", "", nil] do
        headers = if type, do: %{"content-type" => type}, else: %{}
        assert LoginGuard.check_headers(headers) == {:error, :unsupported_media_type}, inspect(type)
      end
    end

    test "names the media type before the site, so a form from another site reads as the wrong type" do
      headers = %{"content-type" => "text/plain", "sec-fetch-site" => "cross-site"}
      assert LoginGuard.check_headers(headers) == {:error, :unsupported_media_type}
    end

    test "refuses another site or a sibling subdomain, in any letter case and with whitespace" do
      for site <- ["cross-site", "same-site", "CROSS-SITE", " same-site "] do
        headers = %{"content-type" => "application/json", "sec-fetch-site" => site}
        assert LoginGuard.check_headers(headers) == {:error, :csrf_rejected}, site
      end
    end
  end

  describe "check_token/3" do
    setup do
      {:ok, token: LoginGuard.new_token()}
    end

    test "accepts the cookie's own value, wherever the cookie sits in the header", %{token: token} do
      for cookie <- ["malachi_csrf=#{token}", "a=1; malachi_csrf=#{token}; b=2", " malachi_csrf=#{token} "] do
        assert LoginGuard.check_token(%{"cookie" => cookie}, %{"csrf_token" => token}, false) == :ok, cookie
      end
    end

    test "reads the __Host- cookie only when cookies are Secure, and the plain one only when not", %{token: token} do
      host = %{"cookie" => "__Host-malachi_csrf=#{token}"}
      plain = %{"cookie" => "malachi_csrf=#{token}"}
      body = %{"csrf_token" => token}

      assert LoginGuard.check_token(host, body, true) == :ok
      assert LoginGuard.check_token(plain, body, true) == {:error, :csrf_rejected}
      assert LoginGuard.check_token(host, body, false) == {:error, :csrf_rejected}
    end

    test "refuses a missing, empty or foreign value on either side", %{token: token} do
      other = LoginGuard.new_token()

      cases = [
        {%{}, %{"csrf_token" => token}},
        {%{"cookie" => "malachi_csrf="}, %{"csrf_token" => ""}},
        {%{"cookie" => "malachi_csrf=#{token}"}, %{}},
        {%{"cookie" => "malachi_csrf=#{token}"}, %{"csrf_token" => other}},
        {%{"cookie" => "malachi_csrf=#{token}"}, %{"csrf_token" => token <> "A"}},
        {%{"cookie" => "malachi_csrf=#{token}"}, %{"csrf_token" => nil}},
        {%{"cookie" => "malachi_csrf=#{token}"}, %{"csrf_token" => [token]}},
        {%{"cookie" => "other_malachi_csrf=#{token}"}, %{"csrf_token" => token}}
      ]

      for {headers, body} <- cases do
        assert LoginGuard.check_token(headers, body, false) == {:error, :csrf_rejected}, inspect({headers, body})
      end
    end

    test "the first cookie of a repeated name counts", %{token: token} do
      headers = %{"cookie" => "malachi_csrf=#{token}; malachi_csrf=planted"}
      assert LoginGuard.check_token(headers, %{"csrf_token" => token}, false) == :ok
      assert LoginGuard.check_token(headers, %{"csrf_token" => "planted"}, false) == {:error, :csrf_rejected}
    end
  end

  test "tokens are unique and URL-safe" do
    tokens = for _ <- 1..200, do: LoginGuard.new_token()
    assert tokens |> Enum.uniq() |> length() == 200
    assert Enum.all?(tokens, &(&1 =~ ~r/\A[A-Za-z0-9_-]{43}\z/))
  end
end
