import assert from "node:assert/strict";
import { describe, test } from "node:test";
import {
  DeliveryIncompleteError,
  orderDelivery,
  type OrderDeliveryOptions,
} from "../../../src/application/deliver-order.js";
import type { Subscription } from "../../../src/domain/subscription.js";
import {
  deliveryKey,
  FixedRateLimiter,
  InMemoryLedger,
  InMemorySubscriptions,
  RecordingNotifier,
} from "../../support/fakes.js";
import { aSubscription, anOrderPlaced, anOrderRejected } from "../../support/fixtures.js";
import { recordingLogger } from "../../support/logger.js";

function setup(subscriptions: Subscription[], overrides: Partial<OrderDeliveryOptions> = {}) {
  const ledger = new InMemoryLedger();
  const notifier = new RecordingNotifier();
  const { logger, lines } = recordingLogger();
  const deliver = orderDelivery({
    subscriptions: new InMemorySubscriptions(subscriptions),
    ledger,
    notifier,
    logger,
    maxAttempts: 3,
    sendTimeoutMs: 1_000,
    concurrency: 2,
    pageSize: 2,
    ...overrides,
  });
  return { deliver, ledger, notifier, lines };
}

async function rejection(promise: Promise<unknown>): Promise<DeliveryIncompleteError> {
  try {
    await promise;
  } catch (error) {
    assert.ok(error instanceof DeliveryIncompleteError);
    return error;
  }
  assert.fail("expected delivery to be incomplete");
}

describe("orderDelivery", () => {
  test("sends once to each of the customer's active subscriptions to the event type, across pages", async () => {
    const own = ["a", "b", "c", "d", "e"].map((id) => aSubscription({ id }));
    const { deliver, notifier } = setup([
      ...own,
      aSubscription({ id: "unverified", status: "pending" }),
      aSubscription({ id: "other-topic", topic: "order.rejected" }),
      aSubscription({ id: "other-customer", userId: "user-2" }),
    ]);
    const event = anOrderPlaced();

    const report = await deliver(event);

    assert.deepEqual(report, { eventId: event.id, sent: 5, skipped: 0, suppressed: 0, abandoned: 0 });
    assert.deepEqual(notifier.sent.map((sent) => sent.subscriptionId).sort(), ["a", "b", "c", "d", "e"]);
  });

  test("tells subscribers of a settlement how their order ended", async () => {
    const { deliver, notifier } = setup([
      aSubscription({ id: "placed" }),
      aSubscription({ id: "rejected", topic: "order.rejected" }),
    ]);

    const report = await deliver(anOrderRejected());

    assert.equal(report.sent, 1);
    assert.deepEqual(
      notifier.sent.map(({ subscriptionId, type }) => [subscriptionId, type]),
      [["rejected", "order.rejected"]],
    );
  });

  test("records deliveries under the event's source and id", async () => {
    const { deliver, ledger } = setup([aSubscription({ id: "a" })]);
    const event = anOrderPlaced();

    await deliver(event);

    assert.equal(ledger.row(deliveryKey(event, "a"))?.status, "sent");
    assert.equal(ledger.row(deliveryKey({ ...event, source: "/elsewhere" }, "a")), undefined);
  });

  test("gives every send a deadline", async () => {
    const { deliver, notifier } = setup([aSubscription({ id: "a" })], { sendTimeoutMs: 10 });

    await deliver(anOrderPlaced());

    const [signal = assert.fail("no signal")] = notifier.signals;
    await new Promise((resolve) => setTimeout(resolve, 30));
    assert.equal(signal.aborted, true);
  });

  test("skips deliveries an earlier attempt already settled", async () => {
    const { deliver, notifier } = setup([aSubscription({ id: "a" })]);
    const event = anOrderPlaced();

    await deliver(event);
    const again = await deliver(event);

    assert.equal(again.skipped, 1);
    assert.equal(notifier.sent.length, 1);
  });

  test("keeps delivering to others when one send fails, and the retry sends only the failed one", async () => {
    const { deliver, ledger, notifier } = setup([aSubscription({ id: "a" }), aSubscription({ id: "b" })]);
    const event = anOrderPlaced();
    notifier.failFor("a");

    const error = await rejection(deliver(event));
    assert.deepEqual(error.unfinished, [{ subscriptionId: "a", reason: "failed", error: "provider rejected a" }]);
    assert.equal(error.report.sent, 1);
    assert.equal(ledger.row(deliveryKey(event, "a"))?.lastError, "provider rejected a");

    notifier.recover("a");
    const retry = await deliver(event);
    assert.deepEqual([retry.sent, retry.skipped], [1, 1]);
    assert.deepEqual(notifier.sent.map((sent) => sent.subscriptionId).sort(), ["a", "b"]);
  });

  test("gives up after the last allowed attempt and logs the abandoned notification", async () => {
    const { deliver, ledger, notifier, lines } = setup([aSubscription({ id: "a" })], { maxAttempts: 2 });
    const event = anOrderPlaced();
    notifier.failFor("a");

    await rejection(deliver(event));
    const final = await deliver(event);

    assert.equal(final.abandoned, 1);
    assert.equal(ledger.row(deliveryKey(event, "a"))?.status, "failed");
    const abandoned = lines.find((line) => line.msg === "notification abandoned");
    assert.deepEqual(
      [abandoned?.level, abandoned?.subscriptionId, abandoned?.attempt, abandoned?.error],
      [40, "a", 2, "provider rejected a"],
    );
    assert.equal((await deliver(event)).skipped, 1);
  });

  test("reports a delivery another worker holds as unfinished", async () => {
    const { deliver, ledger } = setup([aSubscription({ id: "a" })]);
    const event = anOrderPlaced();
    await ledger.claim(deliveryKey(event, "a"));

    const error = await rejection(deliver(event));
    assert.deepEqual(error.unfinished, [{ subscriptionId: "a", reason: "in_flight" }]);
  });

  describe("after another worker took over an expired lease", () => {
    // The takeover happens while this worker is still sending, as it would after a slow provider call.
    function overtaken(options: { failing?: boolean; maxAttempts?: number; limited?: boolean } = {}) {
      const event = anOrderPlaced();
      const ledger = new InMemoryLedger();
      const { logger, lines } = recordingLogger();
      const send = () => {
        ledger.takeOver(deliveryKey(event, "a"));
        return options.failing ? Promise.reject(new Error("provider timeout")) : Promise.resolve();
      };
      const deliver = orderDelivery({
        subscriptions: new InMemorySubscriptions([aSubscription({ id: "a" })]),
        ledger,
        notifier: { send },
        rateLimiter: options.limited
          ? {
              tryAcquire: () => {
                ledger.takeOver(deliveryKey(event, "a"));
                return Promise.resolve(false);
              },
            }
          : undefined,
        logger,
        maxAttempts: options.maxAttempts ?? 3,
        sendTimeoutMs: 1_000,
        concurrency: 1,
        pageSize: 10,
      });
      return { event, ledger, lines, run: () => rejection(deliver(event)) };
    }

    for (const [label, options, during] of [
      ["a successful send", {}, "markSent"],
      ["a failed send", { failing: true }, "release"],
      ["the last failed attempt", { failing: true, maxAttempts: 1 }, "markFailed"],
      ["a rate limited send", { limited: true }, "markSuppressed"],
    ] as const) {
      test(`${label} leaves the new owner's row alone and is reported as a lost lease`, async () => {
        const { event, ledger, lines, run } = overtaken(options);

        const error = await run();

        assert.deepEqual(error.unfinished, [{ subscriptionId: "a", reason: "lease_lost" }]);
        assert.deepEqual(ledger.row(deliveryKey(event, "a")), { status: "pending", attempts: 2, leased: true });
        const lost = lines.find((line) => line.msg === "delivery lease lost");
        assert.deepEqual([lost?.level, lost?.attempt, lost?.during], [40, 1, during]);
      });
    }
  });

  test("records a rate limited delivery as suppressed without sending", async () => {
    const { deliver, ledger, notifier } = setup([aSubscription({ id: "a" })], {
      rateLimiter: new FixedRateLimiter(false),
    });
    const event = anOrderPlaced();

    assert.equal((await deliver(event)).suppressed, 1);
    assert.equal(notifier.sent.length, 0);
    assert.equal(ledger.row(deliveryKey(event, "a"))?.status, "suppressed");
  });

  test("releases the claim when the rate limiter is unavailable", async () => {
    const { deliver, ledger } = setup([aSubscription({ id: "a" })], {
      rateLimiter: new FixedRateLimiter(new Error("redis down")),
    });
    const event = anOrderPlaced();

    const error = await rejection(deliver(event));
    assert.equal(error.unfinished[0]?.error, "redis down");
    assert.equal(ledger.row(deliveryKey(event, "a"))?.leased, false);
  });

  test("never runs more sends at once than the concurrency limit", async () => {
    let active = 0;
    let peak = 0;
    const { deliver } = setup(
      Array.from({ length: 6 }, (_, index) => aSubscription({ id: `s${index}` })),
      {
        concurrency: 3,
        pageSize: 10,
        notifier: {
          async send() {
            active += 1;
            peak = Math.max(peak, active);
            await new Promise((resolve) => setImmediate(resolve));
            active -= 1;
          },
        },
      },
    );

    assert.equal((await deliver(anOrderPlaced())).sent, 6);
    assert.equal(peak, 3);
  });

  test("returns an empty report when nobody is subscribed", async () => {
    const { deliver } = setup([]);
    assert.equal((await deliver(anOrderPlaced())).sent, 0);
  });
});
