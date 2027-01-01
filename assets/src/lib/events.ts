import { createParser } from "eventsource-parser";
import { ApiError, request } from "./api";
import { parseJson } from "./json";

export type ServerEvent = { event: string; id: string | undefined; data: unknown };

/**
 * Reads one event stream to its end, calling `onEvent` for each event and `onBytes` for any sign of life. False when
 * the server says there is nothing after the last event.
 */
export async function readEvents(
  url: string,
  options: {
    signal: AbortSignal;
    lastEventId?: string | undefined;
    onOpen?: () => void;
    onEvent: (event: ServerEvent) => void;
    onBytes?: () => void;
    onRetry?: (ms: number) => void;
  },
): Promise<boolean> {
  const headers: Record<string, string> = { accept: "text/event-stream" };
  if (options.lastEventId) headers["last-event-id"] = options.lastEventId;
  const response = await request(url, { signal: options.signal, headers });
  options.onOpen?.();
  if (response.status === 204 || !response.body) return false;

  const parser = createParser({
    onEvent: ({ event, id, data }) => options.onEvent({ event: event ?? "message", id, data: parseJson(data) }),
    ...(options.onRetry ? { onRetry: options.onRetry } : {}),
  });
  const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
  for (;;) {
    const { done, value } = await reader.read();
    if (done) return true;
    options.onBytes?.();
    parser.feed(value);
  }
}

/** How long to wait before asking again: what the server said, or `fallback`. */
export function retryAfter(error: unknown, fallback: number): number {
  const ms = error instanceof ApiError ? Number(error.problem.retry_after_ms) : Number.NaN;
  return Number.isFinite(ms) ? Math.max(ms, fallback) : fallback;
}
