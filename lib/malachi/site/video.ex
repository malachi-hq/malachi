defmodule Malachi.Site.Video do
  @moduledoc """
  The player script of the blog's videos.

  A video element asks for nothing but its poster until it plays (`preload="none"`, `Malachi.Site.Markdown`), so a
  page's videos do not take bandwidth from its images while it loads. `site/ui_kits/website/video.js`, inlined after
  a post that shows a video, plays each one while it is in view and pauses it when it leaves. A video the reader
  paused stays paused. For a reader who asked for reduced motion, or with JavaScript off, nothing starts by itself
  and the browser's controls play it.

  Like the theme switch (`Malachi.Site.Theme`), the script is read from the checkout when the site is staged, and
  `Malachi.Site.Blog` checks that a page carries it byte for byte.
  """

  @source "site/ui_kits/website/video.js"

  @doc "Where the player's script lives, relative to the checkout."
  @spec source() :: Path.t()
  def source, do: @source

  @doc "The player's script from the checkout at `root`, or an error that names the file."
  @spec script(Path.t()) :: {:ok, String.t()} | {:error, String.t()}
  def script(root) do
    case File.read(Path.join(root, @source)) do
      {:ok, text} -> {:ok, String.trim(text)}
      {:error, _} -> {:error, "#{@source} cannot be read, and a post shows a video"}
    end
  end

  @doc "The script element a page carries after a post that shows a video, or nothing for any other page."
  @spec element(String.t() | nil) :: String.t()
  def element(nil), do: ""
  def element(script), do: "<script>" <> script <> "</script>\n"
end
