import assert from "node:assert/strict";
import { describe, mock, test } from "node:test";
import type { OutboxRelay, RelayBatch } from "../../../src/application/ports.js";
import { relayOutbox } from "../../../src/application/relay-outbox.js";

const batch = (published: number, parked = 0): RelayBatch => ({
  published,
  parked: Array.from({ length: parked }, (_, index) => ({
    id: `e-${index}`,
    aggregateId: "s-1",
    type: "subscription.created",
    error: "Broker: Message size too large",
  })),
});

/** Replays `results` one per pass, then aborts. */
function scripted(results: (RelayBatch | Error)[], stop: AbortController): OutboxRelay {
  return {
    backlog: () => Promise.resolve({ oldestAgeSeconds: results.length, parked: 0 }),
    publishBatch: (limit) => {
      assert.equal(limit, 10);
      const next = results.shift();
      if (next === undefined) {
        stop.abort();
        return Promise.resolve(batch(0));
      }
      return next instanceof Error ? Promise.reject(next) : Promise.resolve(next);
    },
  };
}

describe("relayOutbox", () => {
  test("drains full batches back to back, reports every pass, then waits, and stops on abort", async () => {
    const stop = new AbortController();
    const batches: RelayBatch[] = [];
    const backlog: number[] = [];

    await relayOutbox(scripted([batch(10), batch(9, 1), batch(3), batch(0)], stop), {
      batchSize: 10,
      idleDelayMs: 1,
      maxBackoffMs: 1,
      signal: stop.signal,
      onBatch: (published) => batches.push(published),
      onBacklog: ({ oldestAgeSeconds }) => backlog.push(oldestAgeSeconds),
    });

    assert.deepEqual(
      batches.map(({ published, parked }) => [published, parked.length]),
      [
        [10, 0],
        [9, 1],
        [3, 0],
      ],
    );
    assert.deepEqual(backlog, [4, 3, 2, 1, 0]);
  });

  test("backs off exponentially after consecutive failures, up to the cap, and resets after a success", async () => {
    mock.timers.enable({ apis: ["setTimeout", "Date"] });
    try {
      const stop = new AbortController();
      const delays: number[] = [];
      const errors: unknown[] = [];
      const down = new Error("broker down");
      const relay = scripted([down, down, down, down, batch(10), down], stop);
      const original = relay.publishBatch.bind(relay);
      let waitingSince = Date.now();
      relay.publishBatch = (limit) => {
        delays.push(Date.now() - waitingSince);
        return original(limit);
      };

      const running = relayOutbox(relay, {
        batchSize: 10,
        idleDelayMs: 100,
        maxBackoffMs: 500,
        signal: stop.signal,
        onError: (error) => {
          errors.push(error);
          waitingSince = Date.now();
        },
        onBatch: () => (waitingSince = Date.now()),
      });
      while (!stop.signal.aborted) {
        await new Promise((resolve) => setImmediate(resolve));
        mock.timers.tick(50);
      }
      await running;

      assert.equal(errors.length, 5);
      assert.deepEqual(delays.slice(1), [100, 200, 400, 500, 0, 100]);
    } finally {
      mock.timers.reset();
    }
  });

  test("returns promptly when aborted during the idle wait", async () => {
    const stop = new AbortController();
    const started = Date.now();
    await relayOutbox(
      {
        backlog: () => Promise.resolve({ oldestAgeSeconds: 0, parked: 0 }),
        publishBatch: () => {
          setImmediate(() => stop.abort());
          return Promise.resolve(batch(0));
        },
      },
      { batchSize: 10, idleDelayMs: 60_000, maxBackoffMs: 60_000, signal: stop.signal },
    );
    assert.ok(Date.now() - started < 5_000);
  });

  test("treats a failed backlog query like a failed batch", async () => {
    const stop = new AbortController();
    const errors: unknown[] = [];
    await relayOutbox(
      {
        backlog: () => {
          stop.abort();
          return Promise.reject(new Error("database down"));
        },
        publishBatch: () => assert.fail("must not publish without a backlog"),
      },
      { batchSize: 10, idleDelayMs: 1, maxBackoffMs: 1, signal: stop.signal, onError: (error) => errors.push(error) },
    );
    assert.equal(errors.length, 1);
  });
});
