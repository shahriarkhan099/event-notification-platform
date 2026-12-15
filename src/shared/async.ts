import timers from "node:timers/promises";

/** Runs `task` over `items` with at most `limit` in flight. `task` must not reject. */
export async function forEachConcurrently<T>(
  items: readonly T[],
  limit: number,
  task: (item: T) => Promise<void>,
): Promise<void> {
  let next = 0;
  const worker = async () => {
    while (next < items.length) {
      const item = items[next++] as T;
      await task(item);
    }
  };
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, worker));
}

/** Resolves after `ms`, or as soon as `signal` aborts. Abort is the only way the timer rejects. */
export async function sleep(ms: number, signal: AbortSignal): Promise<void> {
  // Looked up on each call rather than imported by name, so node:test's mock timers can replace it.
  await timers.setTimeout(ms, undefined, { signal }).catch(() => undefined);
}
