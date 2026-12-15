import assert from "node:assert/strict";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, test } from "node:test";
import type { DatabaseConfig } from "../../../src/infrastructure/config.js";
import { poolConfig } from "../../../src/infrastructure/prisma/client.js";

const config: DatabaseConfig = {
  url: "postgresql://app:s3cret@db.internal:5432/notifications?sslmode=require&sslcert=/ca.pem&application_name=api",
  poolMax: 4,
  tls: undefined,
  statementTimeoutMs: 10_000,
  idleInTransactionTimeoutMs: 30_000,
};

describe("poolConfig", () => {
  test("bounds statements and idle transactions, and takes TLS from the config rather than the url", () => {
    assert.deepEqual(poolConfig(config), {
      connectionString: "postgresql://app:s3cret@db.internal:5432/notifications?application_name=api",
      max: 4,
      connectionTimeoutMillis: 5_000,
      statement_timeout: 10_000,
      idle_in_transaction_session_timeout: 30_000,
      ssl: undefined,
    });
  });

  test("verifies the server against the system CAs, or the configured bundle", () => {
    assert.deepEqual(poolConfig({ ...config, tls: { caFile: undefined } }).ssl, { rejectUnauthorized: true });

    const caFile = join(mkdtempSync(join(tmpdir(), "ca-")), "bundle.pem");
    writeFileSync(caFile, "-----BEGIN CERTIFICATE-----\n");
    assert.deepEqual(poolConfig({ ...config, tls: { caFile } }).ssl, {
      rejectUnauthorized: true,
      ca: "-----BEGIN CERTIFICATE-----\n",
    });
  });
});
