import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { createServer, type AddressInfo } from "node:net";
import { createInterface } from "node:readline";
import { after, beforeEach, describe, test } from "node:test";
import { createTestDatabase, resetDatabase } from "../support/database.js";

const db = createTestDatabase();
beforeEach(() => resetDatabase(db));
after(() => db.$disconnect());

type Started = {
  child: ChildProcess;
  lines: Record<string, unknown>[];
  stderr: () => string;
  /** Settles once the process has exited and its output has been read. */
  exited: Promise<number | null>;
  done: boolean;
};

/** Runs an entry point the way its container does, with this repo's .env, and collects its JSON log lines. */
function start(entry: string, env: Record<string, string> = {}): Started {
  const child = spawn(process.execPath, ["--import", "tsx", `src/bin/${entry}.ts`], {
    env: { ...process.env, LOG_LEVEL: "info", ...env },
    stdio: ["ignore", "pipe", "pipe"],
  });
  const lines: Record<string, unknown>[] = [];
  createInterface({ input: child.stdout }).on("line", (line) =>
    lines.push(JSON.parse(line) as Record<string, unknown>),
  );
  const errors: Buffer[] = [];
  child.stderr.on("data", (chunk: Buffer) => errors.push(chunk));
  const started: Started = {
    child,
    lines,
    stderr: () => Buffer.concat(errors).toString(),
    exited: once(child, "close").then(([code]) => {
      started.done = true;
      return code as number | null;
    }),
    done: false,
  };
  return started;
}

async function logged(started: Started, msg: string, timeoutMs = 20_000): Promise<Record<string, unknown>> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const line = started.lines.find((candidate) => candidate.msg === msg);
    if (line) return line;
    if (started.done) assert.fail(`exited before logging "${msg}": ${JSON.stringify(started.lines)}`);
    if (Date.now() > deadline) assert.fail(`timed out waiting for "${msg}"`);
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
}

async function stop(started: Started): Promise<number | null> {
  started.child.kill("SIGTERM");
  return started.exited;
}

async function freePort(): Promise<number> {
  const server = createServer().listen(0, "127.0.0.1");
  await once(server, "listening");
  const { port } = server.address() as AddressInfo;
  server.close();
  await once(server, "close");
  return port;
}

const api = {
  AUTH_ISSUER: "https://identity.test/",
  AUTH_AUDIENCE: "notification-api",
  AUTH_JWKS_URL: "https://identity.test/jwks",
  VERIFICATION_SECRET: "a-verification-secret-of-32-chars",
};

describe("entry points", () => {
  test("the API serves health checks and drains on SIGTERM", async () => {
    const port = await freePort();
    const server = start("api", { ...api, PORT: String(port) });
    try {
      await logged(server, "listening");
      const live = await fetch(`http://127.0.0.1:${port}/health/live`);
      const ready = await fetch(`http://127.0.0.1:${port}/health/ready`);
      assert.deepEqual([live.status, ready.status], [200, 200]);
    } finally {
      assert.equal(await stop(server), 0);
    }
    assert.equal((await logged(server, "shutting down")).reason, "SIGTERM");
  });

  test("the API refuses to start with invalid configuration", async () => {
    const server = start("api", { ...api, VERIFICATION_SECRET: "short" });

    assert.equal(await server.exited, 1);
    assert.match(server.stderr(), /must be at least 32 characters\s+→ at VERIFICATION_SECRET/);
  });

  test("the outbox relay publishes committed changes and stops on SIGTERM", async () => {
    const relay = start("outbox-relay", { OUTBOX_POLL_INTERVAL_MS: "100" });
    try {
      await logged(relay, "outbox relay started");
      await db.outbox.create({
        data: { aggregateId: crypto.randomUUID(), type: "subscription.deleted", payload: { userId: "user-1" } },
      });
      assert.equal((await logged(relay, "published outbox batch")).count, 1);
    } finally {
      assert.equal(await stop(relay), 0);
    }
    assert.equal(await db.outbox.count({ where: { publishedAt: null } }), 0);
  });

  test("the order consumer joins its group and stops on SIGTERM", async () => {
    const consumer = start("order-consumer", { KAFKA_GROUP_ID: `processes-${crypto.randomUUID()}` });
    try {
      await logged(consumer, "order consumer started", 40_000);
    } finally {
      assert.equal(await stop(consumer), 0);
    }
  });

  test("the prune task runs once and exits 0", async () => {
    const prune = start("prune");

    assert.equal(await prune.exited, 0);
    assert.deepEqual((await logged(prune, "pruned expired records")).outbox, 0);
  });
});
