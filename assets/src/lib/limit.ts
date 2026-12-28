/** Runs at most `most` of the given tasks at once; the others wait their turn, or leave when stopped. */
export function limiter(most: number) {
  let running = 0;
  const waiting: (() => void)[] = [];
  const release = () => {
    running -= 1;
    waiting.shift()?.();
  };
  return async function run<T>(task: () => Promise<T>, signal?: AbortSignal): Promise<T> {
    if (running >= most) {
      await new Promise<void>((resolve, reject) => {
        waiting.push(resolve);
        signal?.addEventListener("abort", () => {
          const place = waiting.indexOf(resolve);
          if (place < 0) return;
          waiting.splice(place, 1);
          reject(signal.reason);
        });
      });
    }
    running += 1;
    try {
      return await task();
    } finally {
      release();
    }
  };
}
