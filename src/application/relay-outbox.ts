import { sleep } from "../shared/async.js";
import type { OutboxBacklog, OutboxRelay, RelayBatch } from "./ports.js";

export type RelayOptions = {
  batchSize: number;
  idleDelayMs: number;
  /** Failed batches are retried after a delay that doubles from `idleDelayMs` up to this cap. */
  maxBackoffMs: number;
  signal: AbortSignal;
  onBatch?: (batch: RelayBatch) => void;
  onBacklog?: (backlog: OutboxBacklog) => void;
  onError?: (error: unknown) => void;
};

/**
 * Drains the outbox until `signal` aborts, reporting the backlog on every pass so a stalled relay is visible.
 * Waits only when caught up, or after a failure.
 */
export async function relayOutbox(relay: OutboxRelay, options: RelayOptions): Promise<void> {
  const { batchSize, idleDelayMs, maxBackoffMs, signal, onBatch, onBacklog, onError } = options;
  let failures = 0;

  while (!signal.aborted) {
    try {
      const backlog = await relay.backlog();
      onBacklog?.(backlog);
      const batch = await relay.publishBatch(batchSize);
      failures = 0;
      const handled = batch.published + batch.parked.length;
      if (handled > 0) onBatch?.(batch);
      if (handled < batchSize) await sleep(idleDelayMs, signal);
    } catch (error) {
      failures += 1;
      onError?.(error);
      await sleep(Math.min(maxBackoffMs, idleDelayMs * 2 ** (failures - 1)), signal);
    }
  }
}
