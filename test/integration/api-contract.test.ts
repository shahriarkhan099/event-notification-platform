import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { after, before, beforeEach, describe, test } from "node:test";
import type { Express } from "express";
import { subscriptionService } from "../../src/application/subscriptions.js";
import { HmacCodeHasher } from "../../src/infrastructure/auth/verification-codes.js";
import { PrismaSubscriptionRepository } from "../../src/infrastructure/prisma/subscription-repository.js";
import { createApp } from "../../src/interfaces/http/app.js";
import { bearer, createTestIdentity } from "../support/auth.js";
import { assertDocumentedResponse, openapi } from "../support/contracts.js";
import { createTestDatabase, resetDatabase } from "../support/database.js";
import { RecordingMetrics, RecordingSender } from "../support/fakes.js";
import { listen, type TestServer } from "../support/http.js";
import { silentLogger } from "../support/logger.js";

const db = createTestDatabase();
const sender = new RecordingSender();
let ready: () => Promise<void> = () => Promise.resolve();
let app: Express;
let server: TestServer;
let customer: Record<string, string>;

before(async () => {
  const identity = await createTestIdentity();
  customer = bearer(await identity.tokenFor("customer-1"));
  app = createApp({
    subscriptions: subscriptionService({
      repository: new PrismaSubscriptionRepository(db),
      codes: new HmacCodeHasher("a".repeat(32)),
      sender,
      limitPerUser: 2,
    }),
    verifyToken: identity.verifyToken,
    readiness: () => ready(),
    metrics: new RecordingMetrics(),
    logger: silentLogger,
  });
  server = await listen(app);
});
beforeEach(async () => {
  ready = () => Promise.resolve();
  await resetDatabase(db);
});
after(async () => {
  await server.close();
  await db.$disconnect();
});

const email = { channel: "email", address: "ada@example.com", topic: "order.confirmed" };

type RequestOptions = { method?: string; body?: unknown; headers?: Record<string, string> };

function send(path: string, { method = "GET", body, headers = {} }: RequestOptions = {}): Promise<Response> {
  return fetch(`${server.url}${path}`, {
    method,
    headers: body === undefined ? headers : { "content-type": "application/json", ...headers },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
}

const subscribe = (body: unknown) => send("/subscriptions", { method: "POST", body, headers: customer });

async function subscriptionId(topic = email.topic): Promise<string> {
  const response = await subscribe({ ...email, topic });
  return ((await response.json()) as { id: string }).id;
}

const verify = (id: string, body: unknown, headers = customer) =>
  send(`/subscriptions/${id}/verification`, { method: "POST", body, headers });

const scenarios: { operation: string; status: number; request: () => Promise<Response> }[] = [
  { operation: "POST /subscriptions", status: 201, request: () => subscribe(email) },
  {
    operation: "POST /subscriptions",
    status: 200,
    request: async () => {
      await subscribe(email);
      return subscribe(email);
    },
  },
  {
    operation: "POST /subscriptions",
    status: 400,
    request: () => subscribe({ channel: "sms", address: "12345", topic: "order.placed" }),
  },
  {
    operation: "POST /subscriptions",
    status: 401,
    request: () => send("/subscriptions", { method: "POST", body: email }),
  },
  {
    operation: "POST /subscriptions",
    status: 409,
    request: async () => {
      await subscriptionId("order.placed");
      await subscriptionId("order.rejected");
      return subscribe(email);
    },
  },
  {
    operation: "POST /subscriptions",
    status: 413,
    request: () => subscribe({ ...email, address: `${"a".repeat(20_000)}@example.com` }),
  },
  {
    operation: "GET /subscriptions",
    status: 200,
    request: async () => {
      await subscriptionId("order.placed");
      await subscriptionId("order.rejected");
      return send("/subscriptions?limit=1", { headers: customer });
    },
  },
  {
    operation: "GET /subscriptions",
    status: 400,
    request: () => send("/subscriptions?limit=500", { headers: customer }),
  },
  { operation: "GET /subscriptions", status: 401, request: () => send("/subscriptions") },
  {
    operation: "DELETE /subscriptions/{id}",
    status: 204,
    request: async () => send(`/subscriptions/${await subscriptionId()}`, { method: "DELETE", headers: customer }),
  },
  {
    operation: "DELETE /subscriptions/{id}",
    status: 401,
    request: () => send(`/subscriptions/${randomUUID()}`, { method: "DELETE" }),
  },
  {
    operation: "DELETE /subscriptions/{id}",
    status: 404,
    request: () => send(`/subscriptions/${randomUUID()}`, { method: "DELETE", headers: customer }),
  },
  {
    operation: "POST /subscriptions/{id}/verification",
    status: 200,
    request: async () => verify(await subscriptionId(), { code: sender.lastCode() }),
  },
  {
    operation: "POST /subscriptions/{id}/verification",
    status: 400,
    request: async () => verify(await subscriptionId(), { code: "12345" }),
  },
  {
    operation: "POST /subscriptions/{id}/verification",
    status: 401,
    request: async () => verify(await subscriptionId(), { code: sender.lastCode() }, {}),
  },
  {
    operation: "POST /subscriptions/{id}/verification",
    status: 404,
    request: () => verify(randomUUID(), { code: "123456" }),
  },
  {
    operation: "POST /subscriptions/{id}/verification",
    status: 410,
    request: async () => {
      const id = await subscriptionId();
      await db.verificationCode.deleteMany();
      return verify(id, { code: sender.lastCode() });
    },
  },
  {
    operation: "POST /subscriptions/{id}/verification",
    status: 413,
    request: async () => verify(await subscriptionId(), { code: sender.lastCode(), padding: "a".repeat(20_000) }),
  },
  {
    operation: "POST /subscriptions/{id}/verification",
    status: 422,
    request: async () => {
      const id = await subscriptionId();
      return verify(id, { code: sender.lastCode() === "000000" ? "000001" : "000000" });
    },
  },
  { operation: "GET /health/live", status: 200, request: () => send("/health/live") },
  { operation: "GET /health/ready", status: 200, request: () => send("/health/ready") },
  {
    operation: "GET /health/ready",
    status: 503,
    request: () => {
      ready = () => Promise.reject(new Error("database unreachable"));
      return send("/health/ready");
    },
  },
];

describe("contracts/openapi.yaml", () => {
  for (const { operation, status, request } of scenarios) {
    test(`${operation} answers ${status} as documented`, async () => {
      const response = await request();

      assert.equal(response.status, status);
      await assertDocumentedResponse(operation, response);
    });
  }

  test("documents every route the app serves, and every response above", () => {
    const paths = openapi.paths as Record<string, Record<string, { responses?: Record<string, unknown> }>>;
    const operations = Object.entries(paths).flatMap(([path, item]) =>
      Object.entries(item).flatMap(([method, { responses }]) =>
        responses ? [{ operation: `${method.toUpperCase()} ${path}`, responses }] : [],
      ),
    );

    assert.deepEqual(
      operations.map(({ operation }) => operation.replaceAll(/\{(\w+)\}/g, ":$1")).sort(),
      routes(app).sort(),
    );
    assert.deepEqual(
      operations
        .flatMap(({ operation, responses }) =>
          Object.keys(responses)
            .filter((status) => status !== "default")
            .map((status) => `${operation} ${status}`),
        )
        .sort(),
      scenarios.map(({ operation, status }) => `${operation} ${String(status)}`).sort(),
    );
  });
});

type Layer = { route?: { path: string; methods: Record<string, boolean> }; handle: { stack?: Layer[] } };

/** Every method and path in Express's own route table. */
function routes(target: Express): string[] {
  const visit = (stack: Layer[]): string[] =>
    stack.flatMap(({ route, handle }) =>
      route
        ? Object.keys(route.methods).map((method) => `${method.toUpperCase()} ${route.path}`)
        : visit(handle.stack ?? []),
    );
  return visit((target.router as unknown as { stack: Layer[] }).stack);
}
