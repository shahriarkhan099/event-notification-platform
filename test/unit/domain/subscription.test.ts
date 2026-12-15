import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { InvalidSubscriptionError, parseNewSubscription } from "../../../src/domain/subscription.js";

const valid = { channel: "email", address: "ada@example.com", topic: "order.placed" };

function issuesOf(input: unknown) {
  try {
    parseNewSubscription("user-1", input);
  } catch (error) {
    assert.ok(error instanceof InvalidSubscriptionError);
    return error.issues.map(({ path, message }) => ({ field: path.join("."), message }));
  }
  assert.fail("expected the input to be rejected");
}

describe("parseNewSubscription", () => {
  test("takes the user from the caller, trims every field and lowercases an email address", () => {
    const parsed = parseNewSubscription("user-1", {
      userId: "someone-else",
      channel: "email",
      address: " Ada@Example.COM ",
      topic: " order.placed ",
    });
    assert.deepEqual(parsed, { userId: "user-1", ...valid });
  });

  test("accepts an E.164 phone number for sms", () => {
    const parsed = parseNewSubscription("user-1", { ...valid, channel: "sms", address: "+8801712345678" });
    assert.equal(parsed.address, "+8801712345678");
  });

  test("rejects a channel other than email or sms", () => {
    assert.deepEqual(issuesOf({ ...valid, channel: "push" }), [{ field: "channel", message: "must be email or sms" }]);
  });

  test("validates the address against its channel", () => {
    assert.deepEqual(
      issuesOf({ ...valid, address: "ada@" }).map((issue) => issue.field),
      ["address"],
    );
    assert.deepEqual(issuesOf({ ...valid, channel: "sms", address: "01712345678" }), [
      { field: "address", message: "must be an E.164 phone number" },
    ]);
  });

  test("accepts only the order events a customer can subscribe to", () => {
    for (const topic of ["order.placed", "order.confirmed", "order.rejected"]) {
      assert.equal(parseNewSubscription("user-1", { ...valid, topic }).topic, topic);
    }
    assert.deepEqual(issuesOf({ ...valid, topic: "order.shipped" }), [
      { field: "topic", message: "must be one of order.placed, order.confirmed, order.rejected" },
    ]);
  });

  test("reports a body that is not an object", () => {
    assert.deepEqual(issuesOf(null), [{ field: "", message: "Invalid input: expected object, received null" }]);
    assert.deepEqual(issuesOf({}), [{ field: "channel", message: "must be email or sms" }]);
    assert.match(new InvalidSubscriptionError([{ path: [], message: "is required" }]).message, /^subscription: /);
  });
});
