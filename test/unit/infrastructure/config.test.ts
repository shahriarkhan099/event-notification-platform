import assert from "node:assert/strict";
import { describe, test } from "node:test";
import {
  ConfigError,
  loadApiConfig,
  loadConsumerConfig,
  loadDeliveryConfig,
  loadPruneConfig,
  loadRelayConfig,
} from "../../../src/infrastructure/config.js";

const database = { DATABASE_URL: "postgresql://app:app@localhost:5432/notifications" };
const auth = {
  AUTH_ISSUER: "https://identity.example.com/",
  AUTH_AUDIENCE: "notification-api",
  AUTH_JWKS_URL: "https://identity.example.com/.well-known/jwks.json",
  VERIFICATION_SECRET: "a-verification-secret-of-32-chars",
};
const sns = { SNS_TOPIC_ARN: "arn:aws:sns:eu-west-1:123456789012:fanout" };
const localDatabase = {
  url: database.DATABASE_URL,
  poolMax: 10,
  tls: undefined,
  statementTimeoutMs: 10_000,
  idleInTransactionTimeoutMs: 30_000,
};

describe("configuration", () => {
  test("applies defaults and ignores blank values", () => {
    const config = loadApiConfig({ ...database, ...auth, PORT: " ", LOG_LEVEL: "" });
    assert.deepEqual(config, {
      environment: "development",
      logLevel: "info",
      database: localDatabase,
      port: 3002,
      telemetry: { otlpEndpoint: undefined },
      auth: { issuer: auth.AUTH_ISSUER, audience: auth.AUTH_AUDIENCE, jwksUrl: auth.AUTH_JWKS_URL },
      snsTopicArn: undefined,
      verification: { secret: auth.VERIFICATION_SECRET },
      subscriptionLimit: 20,
    });
  });

  test("requires TLS to the database in production, verified against an optional CA bundle", () => {
    const production = { ...database, NODE_ENV: "production", ...sns };

    assert.deepEqual(loadPruneConfig(production).database.tls, { caFile: undefined });
    assert.deepEqual(loadPruneConfig({ ...production, DATABASE_CA_FILE: "/etc/ssl/rds.pem" }).database.tls, {
      caFile: "/etc/ssl/rds.pem",
    });
    assert.throws(() => loadPruneConfig({ ...production, DATABASE_TLS: "disable" }), /must be verify-full/);
    assert.throws(() => loadPruneConfig({ ...database, DATABASE_CA_FILE: "/etc/ssl/rds.pem" }), /DATABASE_TLS/);
    assert.deepEqual(loadPruneConfig({ ...database, DATABASE_TLS: "verify-full" }).database.tls, {
      caFile: undefined,
    });
    assert.equal(loadPruneConfig(database).database.tls, undefined);
  });

  test("bounds statements and idle transactions, with overridable limits", () => {
    const config = loadPruneConfig({
      ...database,
      DATABASE_STATEMENT_TIMEOUT_MS: "2000",
      DATABASE_IDLE_IN_TRANSACTION_TIMEOUT_MS: "5000",
    });
    assert.deepEqual([config.database.statementTimeoutMs, config.database.idleInTransactionTimeoutMs], [2000, 5000]);
  });

  test("rejects a missing database url and an out of range port, naming both", () => {
    assert.throws(
      () => loadApiConfig({ ...auth, PORT: "70000" }),
      (error: unknown) =>
        error instanceof ConfigError && error.message.includes("DATABASE_URL") && error.message.includes("PORT"),
    );
    assert.throws(() => loadApiConfig({ ...auth, DATABASE_URL: "mysql://localhost/db" }), ConfigError);
    assert.throws(
      () => loadApiConfig({ ...database, ...auth, OTEL_EXPORTER_OTLP_ENDPOINT: "grpc://collector" }),
      ConfigError,
    );
  });

  test("refuses to start the API without an identity provider, or with plain HTTP keys in production", () => {
    assert.throws(() => loadApiConfig(database), /AUTH_ISSUER[\s\S]*AUTH_AUDIENCE[\s\S]*AUTH_JWKS_URL/);

    const local = { ...database, ...auth, AUTH_JWKS_URL: "http://localhost:8091/default/jwks" };
    assert.equal(loadApiConfig(local).auth.jwksUrl, local.AUTH_JWKS_URL);
    assert.throws(() => loadApiConfig({ ...local, NODE_ENV: "production", ...sns }), /must use https in production/);
  });

  test("needs a long verification secret, and SNS in production to send codes", () => {
    assert.throws(() => loadApiConfig({ ...database, ...auth, VERIFICATION_SECRET: "short" }), /at least 32/);
    assert.throws(() => loadApiConfig({ ...database, ...auth, NODE_ENV: "production" }), /SNS_TOPIC_ARN/);

    const config = loadApiConfig({ ...database, ...auth, ...sns, NODE_ENV: "production", SUBSCRIPTION_LIMIT: "5" });
    assert.deepEqual([config.snsTopicArn, config.subscriptionLimit], [sns.SNS_TOPIC_ARN, 5]);
  });

  test("parses a comma separated broker list for the relay", () => {
    const config = loadRelayConfig({
      ...database,
      KAFKA_BROKERS: " a:9092 , b:9092 ,",
      OUTBOX_BATCH_SIZE: "50",
      OTEL_EXPORTER_OTLP_ENDPOINT: "http://collector:4318",
    });
    assert.deepEqual(config.kafka, {
      brokers: ["a:9092", "b:9092"],
      clientId: "notification-platform",
      credentials: undefined,
    });
    assert.deepEqual(config.telemetry, { otlpEndpoint: "http://collector:4318" });
    assert.deepEqual(config.outbox, { batchSize: 50, pollIntervalMs: 1000, maxBackoffMs: 30_000 });
    assert.throws(() => loadRelayConfig({ ...database, KAFKA_BROKERS: "," }), /at least one broker/);
  });

  test("enables rate limiting only with both a limit and redis", () => {
    assert.equal(loadDeliveryConfig(database).rateLimit, undefined);
    assert.throws(() => loadDeliveryConfig({ ...database, DELIVERY_RATE_LIMIT: "5" }), /REDIS_URL/);
    const config = loadDeliveryConfig({ ...database, DELIVERY_RATE_LIMIT: "5", REDIS_URL: "redis://localhost:6379" });
    assert.deepEqual(config.rateLimit, { redisUrl: "redis://localhost:6379", limit: 5, windowSeconds: 3600 });
  });

  test("refuses to run production delivery without an SNS topic", () => {
    assert.throws(() => loadDeliveryConfig({ ...database, NODE_ENV: "production" }), /SNS_TOPIC_ARN/);
    const config = loadDeliveryConfig({
      ...database,
      NODE_ENV: "production",
      SNS_TOPIC_ARN: "arn:aws:sns:eu-west-1:123456789012:fanout",
    });
    assert.equal(config.snsTopicArn, "arn:aws:sns:eu-west-1:123456789012:fanout");
    assert.deepEqual(config.delivery, {
      leaseSeconds: 300,
      sendTimeoutMs: 10_000,
      maxAttempts: 5,
      concurrency: 8,
      pageSize: 500,
    });
  });

  test("keeps every send well inside the delivery lease", () => {
    const lease = { ...database, DELIVERY_LEASE_SECONDS: "30" };
    assert.equal(loadDeliveryConfig({ ...lease, DELIVERY_SEND_TIMEOUT_MS: "29999" }).delivery.sendTimeoutMs, 29_999);
    assert.throws(
      () => loadDeliveryConfig({ ...lease, DELIVERY_SEND_TIMEOUT_MS: "30000" }),
      /shorter than DELIVERY_LEASE_SECONDS[\s\S]*at DELIVERY_SEND_TIMEOUT_MS/,
    );
  });

  test("combines delivery and kafka settings for the consumer", () => {
    const config = loadConsumerConfig({ ...database, KAFKA_BROKERS: "localhost:9092" });
    assert.equal(config.kafka.groupId, "notification-delivery");
    assert.equal(config.delivery.maxAttempts, 5);
    assert.throws(() => loadConsumerConfig({ ...database, KAFKA_BROKERS: "k:9092", DELIVERY_RATE_LIMIT: "1" }));
  });

  test("keeps deliveries longer than outbox rows by default and caps the prune batch", () => {
    assert.deepEqual(loadPruneConfig(database).retention, { outboxDays: 7, deliveryDays: 30, batchSize: 1000 });

    const config = loadPruneConfig({
      ...database,
      OUTBOX_RETENTION_DAYS: "1",
      DELIVERY_RETENTION_DAYS: "90",
      PRUNE_BATCH_SIZE: "500",
    });
    assert.deepEqual(config.retention, { outboxDays: 1, deliveryDays: 90, batchSize: 500 });
    assert.throws(() => loadPruneConfig({ ...database, PRUNE_BATCH_SIZE: "100000" }), /PRUNE_BATCH_SIZE/);
  });

  test("takes Kafka credentials only as a pair", () => {
    const brokers = { ...database, KAFKA_BROKERS: "b-1.kafka.internal:9096" };
    const config = loadConsumerConfig({ ...brokers, KAFKA_SASL_USERNAME: "consumer", KAFKA_SASL_PASSWORD: "s3cret" });

    assert.deepEqual(config.kafka.credentials, { username: "consumer", password: "s3cret" });
    assert.throws(
      () => loadRelayConfig({ ...brokers, KAFKA_SASL_USERNAME: "relay" }),
      /is required with KAFKA_SASL_USERNAME/,
    );
    assert.throws(
      () => loadConsumerConfig({ ...brokers, KAFKA_SASL_PASSWORD: "s3cret" }),
      /is required with KAFKA_SASL_PASSWORD/,
    );
  });
});
