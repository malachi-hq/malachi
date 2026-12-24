defmodule Malachi.Console.StreamAccess do
  @moduledoc """
  Keeps a Server-Sent Events stream honest about who opened it. A stream is admitted once, like any other
  request, and then stays open for as long as the client does, so a session or an API token revoked or
  expired in the meantime, or a user who lost the role, would go on reading through it. Both streams
  (`GET /stream` on the dashboard and `GET /api/v1/stream` on the console) therefore ask this module before
  they write: at most every 10 seconds it checks the credential and the role again
  (`Malachi.Console.Access.recheck/3`), and the stream ends when they no longer admit it. The client's
  reconnection is then refused, counted and audited as a request.

  A stream opened with authentication disabled has no credential, and is not checked again.

  The deadline is kept on the monotonic clock in the stream's own loop rather than as a timer message, so a
  stream that never goes quiet is still checked, and one that ends leaves no message behind in a connection
  process that may serve another request.
  """

  alias Malachi.Console.Access

  @default_recheck_ms 10_000

  @type t :: %{subject: Access.subject(), level: Access.level(), origin: Access.origin(), due: integer() | :never}

  @doc "Starts watching a stream `subject` was just admitted to at `level`, with the request's `origin`."
  @spec watch(Access.subject(), Access.level(), Access.origin()) :: t()
  def watch(subject, level, origin),
    do: schedule(%{subject: subject, level: level, origin: origin, due: :never})

  @doc "Whether the stream may go on: the watch to carry forward, or why it has to end."
  @spec check(t()) :: {:ok, t()} | {:error, term()}
  def check(%{due: :never} = watch), do: {:ok, watch}

  def check(watch) do
    if now() >= watch.due do
      with {:ok, _subject} <- Access.recheck(watch.subject, watch.level, watch.origin), do: {:ok, schedule(watch)}
    else
      {:ok, watch}
    end
  end

  @doc "How long a loop may wait for something to write: `idle_ms`, or less when the next check is due sooner."
  @spec wait_ms(t(), non_neg_integer()) :: non_neg_integer()
  def wait_ms(%{due: :never}, idle_ms), do: idle_ms
  def wait_ms(watch, idle_ms), do: (watch.due - now()) |> max(0) |> min(idle_ms)

  defp schedule(watch) do
    if watch.subject.authenticated,
      do: %{watch | due: now() + Application.get_env(:malachi, :stream_recheck_ms, @default_recheck_ms)},
      else: watch
  end

  defp now, do: System.monotonic_time(:millisecond)
end
