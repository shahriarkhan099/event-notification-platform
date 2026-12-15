import assert from "node:assert/strict";
import { afterEach, describe, mock, test } from "node:test";
import type { KafkaJS } from "@confluentinc/kafka-javascript";
import type { DeliverOrder } from "../../../src/application/deliver-order.js";
import { withBackoff } from "../../../src/interfaces/kafka/backoff.js";
import { handleOrderMessage, startOrderConsumer } from "../../../src/interfaces/kafka/order-consumer.js";
import { anOrderPlaced } from "../../support/fixtures.js";
import { recordingLogger, silentLogger } from "../../support/logger.js";
import { finishedSpans, upstream } from "../../support/tracing.js";

type EachMessagePayload = KafkaJS.EachMessagePayload;

function payload(value: string | null, onPause: () => () => void = () => () => undefined): EachMessagePayload {
  return {
    topic: "orders.events",
    partition: 0,
    message: {
      key: null,
      value: value === null ? null : Buffer.from(value),
      deserializedKey: { key: null, error: null },
      deserializedValue: { value: null, error: null },
      offset: "7",
      timestamp: "0",
      attributes: 0,
      headers: {},
    },
    heartbeat: () => Promise.resolve(),
    pause: onPause,
  };
}

const deliverNothing: DeliverOrder = (event) =>
  Promise.resolve({ eventId: event.id, sent: 0, skipped: 0, suppressed: 0, abandoned: 0 });

describe("handleOrderMessage", () => {
  test("delivers an order.placed event and logs the report with its offset", async () => {
    const { logger, lines } = recordingLogger();
    const delivered: string[] = [];
    const event = anOrderPlaced();

    await handleOrderMessage(
      payload(JSON.stringify(event)),
      (received) => {
        delivered.push(received.id);
        return deliverNothing(received);
      },
      logger,
    );

    assert.deepEqual(delivered, [event.id]);
    assert.deepEqual(
      [lines.at(-1)?.level, lines.at(-1)?.msg, lines.at(-1)?.offset, lines.at(-1)?.source],
      [30, "order event delivered", "7", "/order-pipeline"],
    );
  });

  test("logs an event with abandoned notifications at warn", async () => {
    const { logger, lines } = recordingLogger();

    await handleOrderMessage(
      payload(JSON.stringify(anOrderPlaced())),
      (event) => Promise.resolve({ eventId: event.id, sent: 1, skipped: 0, suppressed: 0, abandoned: 1 }),
      logger,
    );

    assert.deepEqual(
      [lines.at(-1)?.level, lines.at(-1)?.msg, lines.at(-1)?.abandoned],
      [40, "order event delivered, some notifications abandoned", 1],
    );
  });

  test("handles the event in a consumer span that continues its producer's trace", async () => {
    finishedSpans.reset();

    await handleOrderMessage(
      payload(JSON.stringify({ ...anOrderPlaced(), traceparent: upstream.traceparent })),
      deliverNothing,
      silentLogger,
    );

    const [span = assert.fail("no span")] = finishedSpans.getFinishedSpans();
    assert.deepEqual(
      [span.name, span.attributes["messaging.system"], span.parentSpanContext?.spanId],
      ["process orders.events", "kafka", upstream.spanId],
    );
  });

  test("skips other event types quietly and malformed bodies with a warning", async () => {
    const { logger, lines } = recordingLogger();
    const fail: DeliverOrder = () => Promise.reject(new Error("must not deliver"));

    await handleOrderMessage(payload(JSON.stringify({ type: "order.cancelled" })), fail, logger);
    await handleOrderMessage(payload(null), fail, logger);

    assert.deepEqual(
      lines.map((line) => line.msg),
      ["ignored order event", "dropped malformed order event"],
    );
  });

  test("propagates an incomplete delivery so the offset is not committed", async () => {
    await assert.rejects(
      handleOrderMessage(
        payload(JSON.stringify(anOrderPlaced())),
        () => Promise.reject(new Error("sns throttled")),
        silentLogger,
      ),
      /sns throttled/,
    );
  });
});

describe("startOrderConsumer", () => {
  test("subscribes to the orders topic and backs off a partition whose message failed", async () => {
    const calls: string[] = [];
    let eachMessage: ((payload: EachMessagePayload) => Promise<void>) | undefined;
    const consumer = {
      connect: () => {
        calls.push("connect");
        return Promise.resolve();
      },
      subscribe: ({ topics }: { topics: string[] }) => {
        calls.push(`subscribe:${topics.join(",")}`);
        return Promise.resolve();
      },
      run: (config: { eachMessage: (payload: EachMessagePayload) => Promise<void> }) => {
        calls.push("run");
        eachMessage = config.eachMessage;
        return Promise.resolve();
      },
    };

    await startOrderConsumer(consumer, "orders.events", () => Promise.reject(new Error("sns throttled")), silentLogger);
    const failing = payload(JSON.stringify(anOrderPlaced()), () => {
      calls.push("pause");
      return () => undefined;
    });
    await assert.rejects(eachMessage?.(failing) ?? Promise.resolve(), /sns throttled/);

    assert.deepEqual(calls, ["connect", "subscribe:orders.events", "run", "pause"]);
  });
});

describe("withBackoff", () => {
  afterEach(() => mock.timers.reset());

  test("pauses a failing partition for a doubling delay and starts over after a success", async () => {
    mock.timers.enable({ apis: ["setTimeout"] });
    const events: string[] = [];
    let healthy = false;
    const handler = withBackoff(() => (healthy ? Promise.resolve() : Promise.reject(new Error("unavailable"))), {
      initialMs: 100,
      maxMs: 300,
    });
    const message = payload("{}", () => {
      events.push("pause");
      return () => events.push("resume");
    });

    const resumedAfter = async () => {
      await assert.rejects(handler(message), /unavailable/);
      let waited = 0;
      while (events.at(-1) !== "resume" && waited < 1_000) {
        mock.timers.tick(1);
        waited += 1;
      }
      return waited;
    };

    assert.deepEqual([await resumedAfter(), await resumedAfter(), await resumedAfter()], [100, 200, 300]);
    healthy = true;
    await handler(message);
    healthy = false;
    assert.equal(await resumedAfter(), 100);
  });

  test("tolerates a consumer that disconnected while the partition was paused", async () => {
    mock.timers.enable({ apis: ["setTimeout"] });
    const handler = withBackoff(() => Promise.reject(new Error("unavailable")));

    await assert.rejects(
      handler(
        payload("{}", () => () => {
          throw new Error("Resume can only be called while connected.");
        }),
      ),
      /unavailable/,
    );

    assert.doesNotThrow(() => mock.timers.tick(500));
  });
});
