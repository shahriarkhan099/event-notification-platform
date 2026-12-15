import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { after, before, beforeEach, describe, test } from "node:test";
import { SpanKind, SpanStatusCode } from "@opentelemetry/api";
import { subscriptionService, type SubscriptionService } from "../../src/application/subscriptions.js";
import { HmacCodeHasher } from "../../src/infrastructure/auth/verification-codes.js";
import { createLogger } from "../../src/infrastructure/logger.js";
import { PrismaSubscriptionRepository } from "../../src/infrastructure/prisma/subscription-repository.js";
import { createApp } from "../../src/interfaces/http/app.js";
import { bearer, createTestIdentity, type TestIdentity } from "../support/auth.js";
import { createTestDatabase, resetDatabase } from "../support/database.js";
import { RecordingMetrics, RecordingSender } from "../support/fakes.js";
import { listen, postJson, type TestServer } from "../support/http.js";
import { recordingLogger, silentLogger } from "../support/logger.js";
import { finishedSpans, upstream } from "../support/tracing.js";
import { waitFor } from "../support/wait.js";

const db = createTestDatabase();
const metrics = new RecordingMetrics();
const sender = new RecordingSender();
const subscriptions = subscriptionService({
  repository: new PrismaSubscriptionRepository(db),
  codes: new HmacCodeHasher("a".repeat(32)),
  sender,
  limitPerUser: 3,
});
let ready: () => Promise<void> = () => Promise.resolve();
let identity: TestIdentity;
let server: TestServer;
let ada: Record<string, string>;
let grace: Record<string, string>;

before(async () => {
  identity = await createTestIdentity();
  ada = bearer(await identity.tokenFor("user-1"));
  grace = bearer(await identity.tokenFor("user-2"));
  server = await listen(
    createApp({
      subscriptions,
      verifyToken: identity.verifyToken,
      readiness: () => ready(),
      metrics,
      logger: silentLogger,
    }),
  );
});
beforeEach(async () => {
  ready = () => Promise.resolve();
  metrics.recorded.length = 0;
  sender.codes.length = 0;
  sender.failure = undefined;
  finishedSpans.reset();
  await resetDatabase(db);
});
after(async () => {
  await server.close();
  await db.$disconnect();
});

type Page = {
  items: { id: string; userId: string; address: string; topic: string; status: string }[];
  nextCursor: string | null;
};

const email = { channel: "email", address: "Ada@Example.com", topic: "order.placed" };
const subscribe = (body: unknown, caller = ada) => postJson(`${server.url}/subscriptions`, body, caller);
const list = async (query = "", caller = ada) =>
  (await (await fetch(`${server.url}/subscriptions${query}`, { headers: caller })).json()) as Page;
const remove = (id: string, caller = ada) =>
  fetch(`${server.url}/subscriptions/${id}`, { method: "DELETE", headers: caller });
const verify = (id: unknown, code: string, caller = ada) =>
  postJson(`${server.url}/subscriptions/${String(id)}/verification`, { code }, caller);

describe("POST /subscriptions", () => {
  test("subscribes the caller with 201 and returns the same subscription with 200 on repeat", async () => {
    const created = await subscribe(email);
    assert.equal(created.status, 201);
    assert.deepEqual(
      [created.body.userId, created.body.address, created.body.status],
      ["user-1", "ada@example.com", "pending"],
    );
    assert.deepEqual(
      sender.codes.map(({ subscriptionId }) => subscriptionId),
      [created.body.id],
    );

    const repeated = await subscribe(email);
    assert.equal(repeated.status, 200);
    assert.equal(repeated.body.id, created.body.id);
    assert.equal(sender.codes.length, 1, "a second code waits for the cooldown");
  });

  test("refuses a subscription past the per-user limit with 409", async () => {
    for (const topic of ["order.placed", "order.confirmed", "order.rejected"]) await subscribe({ ...email, topic });

    const refused = await subscribe({ ...email, address: "other@example.com" });

    assert.equal(refused.status, 409);
    assert.equal(refused.body.detail, "A user can have at most 3 subscriptions.");
    assert.equal((await subscribe(email, grace)).status, 201);
  });

  test("keeps no code when it cannot be sent, so subscribing again retries at once", async () => {
    sender.failure = new Error("sns unavailable");
    assert.equal((await subscribe(email)).status, 500);
    assert.equal(await db.verificationCode.count(), 0);

    sender.failure = undefined;
    const retried = await subscribe(email);
    assert.deepEqual([retried.status, sender.codes.length], [200, 1]);
  });

  test("points at each invalid field in the body", async () => {
    const response = await subscribe({ ...email, channel: "sms", address: "12" });

    assert.equal(response.status, 400);
    assert.equal(response.headers.get("content-type"), "application/problem+json; charset=utf-8");
    assert.deepEqual(response.body, {
      type: "about:blank",
      title: "Bad Request",
      status: 400,
      detail: "One or more fields are invalid.",
      errors: [{ detail: "must be an E.164 phone number", pointer: "#/address" }],
    });
    assert.equal(await db.subscription.count(), 0);
  });

  test("answers malformed and oversized bodies with a 4xx problem", async () => {
    const malformed = await subscribe("{");
    assert.deepEqual([malformed.status, malformed.body.title], [400, "Bad Request"]);

    const oversized = await subscribe({ ...email, address: `${"a".repeat(20_000)}@example.com` });
    assert.deepEqual([oversized.status, oversized.body.title], [413, "Payload Too Large"]);
  });
});

describe("POST /subscriptions/:id/verification", () => {
  test("activates the subscription with the code that was sent, and is idempotent", async () => {
    const created = await subscribe(email);

    const verified = await verify(created.body.id, sender.lastCode());
    assert.deepEqual([verified.status, verified.body.id, verified.body.status], [200, created.body.id, "active"]);
    assert.deepEqual(
      (await list()).items.map((item) => item.status),
      ["active"],
    );

    const again = await verify(created.body.id, "000000");
    assert.deepEqual([again.status, again.body.status], [200, "active"]);
  });

  test("activates further topics for an address the caller already verified", async () => {
    const created = await subscribe(email);
    await verify(created.body.id, sender.lastCode());

    const another = await subscribe({ ...email, topic: "order.confirmed" });

    assert.deepEqual([another.status, another.body.status, sender.codes.length], [201, "active", 1]);
  });

  test("counts wrong codes and answers 410 once the guesses are used up", async () => {
    const created = await subscribe(email);
    const wrong = sender.lastCode() === "000000" ? "000001" : "000000";

    for (let guess = 1; guess <= 5; guess++) {
      const response = await verify(created.body.id, wrong);
      assert.deepEqual([response.status, response.body.detail], [422, "The code is incorrect."], `guess ${guess}`);
    }
    const exhausted = await verify(created.body.id, sender.lastCode());

    assert.equal(exhausted.status, 410);
    assert.equal(exhausted.body.detail, "No code is waiting for this subscription. Subscribe again to get a new one.");
  });

  test("answers 410 for an expired code", async () => {
    const created = await subscribe(email);
    await db.verificationCode.updateMany({ data: { expiresAt: new Date(Date.now() - 1_000) } });

    assert.equal((await verify(created.body.id, sender.lastCode())).status, 410);
  });

  test("hides another user's subscription, as well as unknown and malformed ids", async () => {
    const created = await subscribe(email);

    for (const [id, caller] of [
      [created.body.id, grace],
      [randomUUID(), ada],
      ["not-a-uuid", ada],
    ] as const) {
      const response = await verify(id, sender.lastCode(), caller);
      assert.deepEqual([response.status, response.body.title], [404, "Not Found"], String(id));
    }
    assert.equal((await list()).items[0]?.status, "pending");
  });

  test("points at a code that is not six digits", async () => {
    const created = await subscribe(email);

    const response = await verify(created.body.id, "12ab56");

    assert.deepEqual(
      [response.status, response.body.errors],
      [400, [{ detail: "must be the 6 digit code that was sent", pointer: "#/code" }]],
    );
  });
});

describe("GET /subscriptions", () => {
  test("pages through the caller's subscriptions with a cursor, never another user's", async () => {
    for (const address of ["a@example.com", "b@example.com", "c@example.com"]) {
      await subscribe({ ...email, address });
    }
    await subscribe(email, grace);

    const first = await list("?limit=2");
    assert.equal(first.items.length, 2);

    const second = await list(`?limit=2&cursor=${String(first.nextCursor)}`);
    assert.deepEqual(
      second.items.map((item) => [item.userId, item.address]),
      [["user-1", "c@example.com"]],
    );
    assert.equal(second.nextCursor, null);
  });

  test("narrows to one topic when asked", async () => {
    await subscribe(email);
    await subscribe({ ...email, topic: "order.confirmed" });

    const page = await list("?topic=order.confirmed");
    assert.deepEqual(
      page.items.map((item) => item.topic),
      ["order.confirmed"],
    );
  });

  test("names each invalid query parameter", async () => {
    const topics = "must be one of order.placed, order.confirmed, order.rejected";
    for (const [query, parameter, detail] of [
      ["?limit=500", "limit", "Too big: expected number to be <=100"],
      ["?limit=0", "limit", "Too small: expected number to be >=1"],
      ["?cursor=nope", "cursor", "must be the nextCursor of an earlier page"],
      ["?topic=order.shipped", "topic", topics],
      ["?topic=order.placed&topic=order.confirmed", "topic", topics],
    ]) {
      const response = await fetch(`${server.url}/subscriptions${query}`, { headers: ada });
      const body = (await response.json()) as { errors: unknown };
      assert.deepEqual([response.status, body.errors], [400, [{ detail, parameter }]], query);
    }
  });
});

describe("DELETE /subscriptions/:id", () => {
  test("unsubscribes the caller with 204", async () => {
    const created = await subscribe(email);

    const response = await remove(String(created.body.id));

    assert.equal(response.status, 204);
    assert.deepEqual((await list()).items, []);
  });

  test("hides another user's subscription, as well as unknown and malformed ids", async () => {
    const created = await subscribe(email);

    for (const [id, caller] of [
      [String(created.body.id), grace],
      [randomUUID(), ada],
      ["not-a-uuid", ada],
    ] as const) {
      const response = await remove(id, caller);
      assert.deepEqual(
        [response.status, await response.json()],
        [404, { type: "about:blank", title: "Not Found", status: 404 }],
        id,
      );
    }
    assert.equal((await list()).items.length, 1);
  });
});

describe("authentication", () => {
  test("challenges a request without a bearer token", async () => {
    for (const headers of [{}, { authorization: "Basic dXNlcjpzZWNyZXQ=" }, { authorization: "Bearer" }]) {
      const response = await fetch(`${server.url}/subscriptions`, { headers });

      assert.equal(response.status, 401);
      assert.equal(response.headers.get("www-authenticate"), "Bearer");
      assert.deepEqual(await response.json(), {
        type: "about:blank",
        title: "Unauthorized",
        status: 401,
        detail: "A bearer token is required.",
      });
    }
  });

  test("rejects an invalid token and logs why, with the token itself redacted", async () => {
    const written: string[] = [];
    const logger = createLogger(
      { service: "notification-api", level: "info" },
      { write: (line) => void written.push(line) },
    );
    const app = await listen(
      createApp({
        subscriptions,
        verifyToken: identity.verifyToken,
        readiness: () => Promise.resolve(),
        metrics,
        logger,
      }),
    );
    const foreign = await identity.issue({ subject: "user-1", audience: "order-api" });
    try {
      const response = await fetch(`${app.url}/subscriptions`, { headers: bearer(foreign) });

      assert.equal(response.status, 401);
      assert.equal(response.headers.get("www-authenticate"), 'Bearer error="invalid_token"');
      assert.equal(
        ((await response.json()) as { detail: string }).detail,
        "The bearer token is invalid or has expired.",
      );
      const lines = written.map((line) => JSON.parse(line) as Record<string, unknown>);
      const rejected = lines.find((line) => line.msg === "rejected bearer token");
      assert.match(String(rejected?.reason), /"aud"/);
      const [span = assert.fail("no span")] = finishedSpans.getFinishedSpans();
      assert.deepEqual(
        [rejected?.trace_id, rejected?.span_id],
        [span.spanContext().traceId, span.spanContext().spanId],
      );
      assert.ok(written.some((line) => line.includes('"authorization":"[redacted]"')));
      assert.equal(written.join("").includes(foreign), false);
    } finally {
      await app.close();
    }
  });
});

describe("operational endpoints", () => {
  test("liveness is always ok and readiness reflects the database check, without a token", async () => {
    assert.equal((await fetch(`${server.url}/health/live`)).status, 200);
    assert.equal((await fetch(`${server.url}/health/ready`)).status, 200);

    ready = () => Promise.reject(new Error("database unreachable"));
    const unavailable = await fetch(`${server.url}/health/ready`);
    assert.deepEqual([unavailable.status, await unavailable.json()], [503, { status: "unavailable" }]);
  });

  test("echoes a safe request id and replaces an unsafe one", async () => {
    const echoed = await fetch(`${server.url}/nope`, { headers: { ...ada, "x-request-id": "req-42" } });
    assert.equal(echoed.headers.get("x-request-id"), "req-42");

    const replaced = await fetch(`${server.url}/nope`, { headers: { ...ada, "x-request-id": "bad id\twith tab" } });
    assert.match(replaced.headers.get("x-request-id") ?? "", /^[0-9a-f-]{36}$/);
  });

  test("records request durations by route pattern", async () => {
    const created = await subscribe(email);
    await list();
    await remove(String(created.body.id));
    await fetch(`${server.url}/nope`, { headers: ada });
    await fetch(`${server.url}/nope`);
    await fetch(`${server.url}/health/live`);

    assert.deepEqual(
      metrics.recorded.map(({ attributes }) => [
        attributes["http.request.method"],
        attributes["http.route"],
        attributes["http.response.status_code"],
      ]),
      [
        ["POST", "/subscriptions", "201"],
        ["GET", "/subscriptions", "200"],
        ["DELETE", "/subscriptions/:id", "204"],
        ["GET", "unmatched", "404"],
        ["GET", "unmatched", "401"],
      ],
    );
  });

  test("records a request the client abandons once, as aborted", async () => {
    const { promise: responded, resolve: respond } = Promise.withResolvers<undefined>();
    const slow = await listen(
      createApp({
        subscriptions: failingSubscriptions(async () => {
          await responded;
          throw new Error("too late");
        }),
        verifyToken: identity.verifyToken,
        readiness: () => Promise.resolve(),
        metrics,
        logger: silentLogger,
      }),
    );
    try {
      const request = fetch(`${slow.url}/subscriptions`, {
        method: "POST",
        headers: { ...ada, "content-type": "application/json" },
        body: JSON.stringify(email),
        signal: AbortSignal.timeout(200),
      });
      await assert.rejects(request, { name: "TimeoutError" });
      await waitFor(() => metrics.recorded[0], "the aborted request to be recorded", 2_000);
      respond(undefined);

      const [span = assert.fail("no span"), ...others] = finishedSpans.getFinishedSpans();
      assert.deepEqual(
        metrics.recorded.map(({ attributes }) => attributes),
        [{ "http.request.method": "POST", "http.route": "/subscriptions", "error.type": "aborted" }],
      );
      assert.deepEqual([span.attributes["error.type"], others.length], ["aborted", 0]);
    } finally {
      await slow.close();
    }
  });

  test("returns a problem for unknown routes", async () => {
    const response = await fetch(`${server.url}/nope`, { headers: ada });
    assert.deepEqual(
      [response.status, await response.json()],
      [404, { type: "about:blank", title: "Not Found", status: 404 }],
    );
  });

  test("hides unexpected errors behind a 500 and logs them", async () => {
    const { logger, lines } = recordingLogger();
    const failing = await listen(
      createApp({
        subscriptions: failingSubscriptions(() => Promise.reject(new Error("connection reset"))),
        verifyToken: identity.verifyToken,
        readiness: () => Promise.resolve(),
        metrics,
        logger,
      }),
    );
    try {
      const response = await postJson(`${failing.url}/subscriptions`, email, ada);
      assert.deepEqual(
        [response.status, response.body],
        [500, { type: "about:blank", title: "Internal Server Error", status: 500 }],
      );
      assert.ok(lines.some((line) => line.msg === "request failed"));
      assert.equal(finishedSpans.getFinishedSpans()[0]?.status.code, SpanStatusCode.ERROR);
    } finally {
      await failing.close();
    }
  });

  test("traces each request in a server span that continues the caller's trace", async () => {
    await fetch(`${server.url}/subscriptions`, { headers: { ...ada, traceparent: upstream.traceparent } });
    await fetch(`${server.url}/nope`, { headers: ada });
    await fetch(`${server.url}/health/live`);

    const [listed = assert.fail("no span"), unmatched, ...others] = finishedSpans.getFinishedSpans();
    assert.deepEqual(
      [listed.name, listed.kind, listed.spanContext().traceId, listed.parentSpanContext?.spanId],
      ["GET /subscriptions", SpanKind.SERVER, upstream.traceId, upstream.spanId],
    );
    assert.deepEqual(listed.attributes, {
      "http.request.method": "GET",
      "url.path": "/subscriptions",
      "http.route": "/subscriptions",
      "http.response.status_code": 200,
    });
    assert.deepEqual([unmatched?.name, unmatched?.attributes["http.route"]], ["GET", undefined]);
    assert.equal(others.length, 0);
  });
});

function failingSubscriptions(create: () => Promise<never>): SubscriptionService {
  const unused = () => Promise.reject(new Error("unused"));
  return { create, list: unused, delete: unused, verify: unused };
}
