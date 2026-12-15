import { readFileSync } from "node:fs";
import { PrismaPg } from "@prisma/adapter-pg";
import type { PoolConfig } from "pg";
import type { DatabaseConfig } from "../config.js";
import { PrismaClient } from "./generated/client.js";

export { PrismaClient };

export function createPrismaClient(config: DatabaseConfig): PrismaClient {
  return new PrismaClient({ adapter: new PrismaPg(poolConfig(config)) });
}

/**
 * TLS comes from DATABASE_TLS alone. node-postgres lets `sslmode` in the URL override it, so those parameters are
 * dropped; they stay in the secret for the Prisma CLI, which runs the migrations.
 */
export function poolConfig(config: DatabaseConfig): PoolConfig {
  const url = new URL(config.url);
  for (const parameter of ["ssl", "sslmode", "sslrootcert", "sslcert", "sslkey", "sslaccept"]) {
    url.searchParams.delete(parameter);
  }
  return {
    connectionString: url.toString(),
    max: config.poolMax,
    connectionTimeoutMillis: 5_000,
    // Bounds a runaway query and a transaction left open by a stalled process, so neither holds locks for long.
    statement_timeout: config.statementTimeoutMs,
    idle_in_transaction_session_timeout: config.idleInTransactionTimeoutMs,
    ssl: config.tls && {
      rejectUnauthorized: true,
      ...(config.tls.caFile && { ca: readFileSync(config.tls.caFile, "utf8") }),
    },
  };
}
