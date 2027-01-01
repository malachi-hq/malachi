defmodule Malachi.Site.VideoTest do
  # The blog's video player, site/ui_kits/website/video.js. These read the real source, so a change to it is checked
  # here; Malachi.Site.BlogTest covers which pages carry it.
  use ExUnit.Case, async: true

  alias Malachi.Site.Video

  @root Path.expand("../../..", __DIR__)

  setup_all do
    {:ok, script} = Video.script(@root)
    {:ok, script: script}
  end

  test "is a self-contained script that loads, stores and sends nothing", %{script: script} do
    refute script =~ ~r/createElement|\.src\s*=|import\(|importScripts|\beval\b|Function\(/
    refute script =~ ~r/innerHTML|outerHTML|insertAdjacentHTML|document\.write/
    refute script =~ ~r/document\.cookie|Storage|indexedDB|fetch\(|XMLHttpRequest|sendBeacon|postMessage/
    refute script =~ ~r{</script}i
  end

  test "starts nothing for a reader who asked for reduced motion", %{script: script} do
    assert script =~ "(prefers-reduced-motion: reduce)"
  end

  test "is one script element, and nothing for a page without it", %{script: script} do
    assert Video.element(script) == "<script>" <> script <> "</script>\n"
    assert Video.element(nil) == ""
  end

  @tag :tmp_dir
  test "a checkout without it is an error that names the file", %{tmp_dir: root} do
    assert Video.script(root) == {:error, "site/ui_kits/website/video.js cannot be read, and a post shows a video"}
  end
end
