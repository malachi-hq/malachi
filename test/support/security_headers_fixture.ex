defmodule Malachi.Test.SecurityHeadersFixture do
  @moduledoc """
  The exact header values the dashboard's security headers are expected to carry, spelled out once for every
  test that pins them. Repeating a value here, instead of reading it from `Malachi.Dashboard.SecurityHeaders`,
  is the point: a test that compares a response with the module's own output passes whatever the module
  builds, so only a literal fails when a feature is dropped from a policy by accident.
  """

  @permissions_policy "accelerometer=(), autoplay=(), camera=(), display-capture=(), " <>
                        "encrypted-media=(), fullscreen=(), geolocation=(), gyroscope=(), " <>
                        "magnetometer=(), microphone=(), midi=(), payment=(), picture-in-picture=(), " <>
                        "publickey-credentials-get=(), screen-wake-lock=(), usb=(), xr-spatial-tracking=()"

  @doc "The deny-all Permissions-Policy value, every feature listed."
  @spec permissions_policy() :: String.t()
  def permissions_policy, do: @permissions_policy
end
