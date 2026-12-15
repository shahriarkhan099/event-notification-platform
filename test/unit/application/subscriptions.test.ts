import assert from "node:assert/strict";
import { describe, test } from "node:test";
import {
  IncorrectCodeError,
  NoActiveCodeError,
  SubscriptionLimitError,
  SubscriptionNotFoundError,
  subscriptionService,
  VERIFICATION,
} from "../../../src/application/subscriptions.js";
import { HmacCodeHasher } from "../../../src/infrastructure/auth/verification-codes.js";
import { InMemorySubscriptions, RecordingSender } from "../../support/fakes.js";

const email = { channel: "email", address: "ada@example.com", topic: "order.placed" };

function setup(limitPerUser = 3) {
  const repository = new InMemorySubscriptions();
  const sender = new RecordingSender();
  const service = subscriptionService({
    repository,
    codes: new HmacCodeHasher("a-test-secret-that-is-long-enough-to-pass"),
    sender,
    limitPerUser,
  });
  return { repository, sender, service };
}

describe("subscriptionService", () => {
  test("creates a pending subscription and sends it a code that activates it", async () => {
    const { sender, service } = setup();

    const { subscription, created } = await service.create("user-1", email);
    assert.deepEqual([created, subscription.status], [true, "pending"]);
    assert.match(sender.lastCode(), /^\d{6}$/);

    const verified = await service.verify("user-1", subscription.id, sender.lastCode());
    assert.equal(verified.status, "active");
  });

  test("activates another subscription to an address the user already verified without a code", async () => {
    const { sender, service } = setup();
    const { subscription } = await service.create("user-1", email);
    await service.verify("user-1", subscription.id, sender.lastCode());

    const second = await service.create("user-1", { ...email, topic: "order.confirmed" });

    assert.equal(second.subscription.status, "active");
    assert.equal(sender.codes.length, 1);
  });

  test("sends a new code when subscribing again, at most once per cooldown", async () => {
    const { repository, sender, service } = setup();
    let now = Date.UTC(2026, 11, 15, 9);
    repository.now = () => now;

    const first = await service.create("user-1", email);
    const repeat = await service.create("user-1", email);
    assert.deepEqual([repeat.created, repeat.subscription.id, sender.codes.length], [false, first.subscription.id, 1]);

    now += VERIFICATION.cooldownSeconds * 1000 + 1;
    await service.create("user-1", email);
    assert.equal(sender.codes.length, 2);
  });

  test("drops the code when it cannot be sent, so the next attempt sends one at once", async () => {
    const { repository, sender, service } = setup();
    sender.failure = new Error("sns unavailable");

    await assert.rejects(service.create("user-1", email), /sns unavailable/);
    assert.equal(repository.codes.size, 0);

    sender.failure = undefined;
    await service.create("user-1", email);
    assert.equal(sender.codes.length, 1);
  });

  test("refuses a subscription beyond the per-user limit, but still returns an existing one", async () => {
    const { service } = setup(2);
    await service.create("user-1", email);
    await service.create("user-1", { ...email, topic: "order.confirmed" });

    await assert.rejects(service.create("user-1", { ...email, topic: "order.rejected" }), SubscriptionLimitError);
    assert.equal((await service.create("user-1", email)).created, false);
    assert.equal((await service.create("user-2", email)).created, true);
  });

  test("rejects a wrong code, and stops accepting any once the attempts are used up", async () => {
    const { sender, service } = setup();
    const { subscription } = await service.create("user-1", email);
    const wrong = sender.lastCode() === "000000" ? "111111" : "000000";

    for (let attempt = 1; attempt <= VERIFICATION.maxAttempts; attempt += 1) {
      await assert.rejects(service.verify("user-1", subscription.id, wrong), IncorrectCodeError);
    }
    await assert.rejects(service.verify("user-1", subscription.id, sender.lastCode()), NoActiveCodeError);
  });

  test("refuses an expired code", async () => {
    const { repository, sender, service } = setup();
    let now = Date.UTC(2026, 11, 15, 9);
    repository.now = () => now;
    const { subscription } = await service.create("user-1", email);

    now += VERIFICATION.ttlSeconds * 1000;

    await assert.rejects(service.verify("user-1", subscription.id, sender.lastCode()), NoActiveCodeError);
  });

  test("treats another user's subscription as missing, and verifying an active one as done", async () => {
    const { repository, sender, service } = setup();
    const { subscription } = await service.create("user-1", email);

    await assert.rejects(service.verify("user-2", subscription.id, sender.lastCode()), SubscriptionNotFoundError);
    await service.verify("user-1", subscription.id, sender.lastCode());
    assert.equal((await service.verify("user-1", subscription.id, "000000")).status, "active");

    repository.activate = () => Promise.resolve(null);
    await assert.rejects(service.verify("user-1", subscription.id, "000000"), SubscriptionNotFoundError);
  });

  test("lists and deletes only the caller's subscriptions", async () => {
    const { service } = setup();
    const { subscription } = await service.create("user-1", email);

    assert.equal((await service.list("user-2", undefined, { limit: 10 })).items.length, 0);
    assert.equal(await service.delete("user-2", subscription.id), false);
    assert.equal(await service.delete("user-1", subscription.id), true);
  });
});
