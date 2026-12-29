/** Runs at most `most` of the given tasks at once; the others wait their turn, or leave when stopped. */
export function limiter(most: number) {
  let running = 0;
  const waiting: (() => void)[] = [];
  const release = () => {
    const next = waiting.shift();
    // the place is handed over, so nobody who comes in between can take it as well
    if (next) next();
    else running -= 1;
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
    } else {
      running += 1;
    }
    try {
      return await task();
    } finally {
      release();
    }
  };
}
