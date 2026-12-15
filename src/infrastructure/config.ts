import { z } from "zod";

export class ConfigError extends Error {
  override readonly name = "ConfigError";
}

const positiveInt = z.coerce.number().int().positive();

const brokerList = z
  .string()
  .transform((value) =>
    value
      .split(",")
      .map((broker) => broker.trim())
      .filter(Boolean),
  )
  .pipe(z.array(z.string()).min(1, "must list at least one broker"));

const snsTopicArn = z.string().startsWith("arn:").optional();

const baseShape = {
  NODE_ENV: z.enum(["development", "test", "production"]).default("development"),
  LOG_LEVEL: z.enum(["fatal", "error", "warn", "info", "debug", "trace", "silent"]).default("info"),
  DATABASE_URL: z.url({ protocol: /^postgres(ql)?$/ }),
  DATABASE_POOL_MAX: positiveInt.max(100).default(10),
  // Defaults to verify-full in production, which is also the only value production accepts.
  DATABASE_TLS: z.enum(["disable", "verify-full"]).optional(),
  DATABASE_CA_FILE: z.string().optional(),
  DATABASE_STATEMENT_TIMEOUT_MS: positiveInt.default(10_000),
  DATABASE_IDLE_IN_TRANSACTION_TIMEOUT_MS: positiveInt.default(30_000),
};

type BaseEnv = z.infer<z.ZodObject<typeof baseShape>>;

function requireDatabaseTlsInProduction(env: BaseEnv, ctx: z.RefinementCtx) {
  if (env.NODE_ENV === "production" && env.DATABASE_TLS === "disable") {
    ctx.addIssue({ code: "custom", path: ["DATABASE_TLS"], message: "must be verify-full in production" });
  }
  if (env.DATABASE_CA_FILE && databaseTls(env) === "disable") {
    ctx.addIssue({ code: "custom", path: ["DATABASE_CA_FILE"], message: "needs DATABASE_TLS=verify-full" });
  }
}

const kafkaShape = {
  KAFKA_BROKERS: brokerList,
  KAFKA_CLIENT_ID: z.string().default("notification-platform"),
  KAFKA_SASL_USERNAME: z.string().optional(),
  KAFKA_SASL_PASSWORD: z.string().optional(),
};

type KafkaEnv = z.infer<z.ZodObject<typeof kafkaShape>>;

function requireBothCredentials(env: KafkaEnv, ctx: z.RefinementCtx) {
  if (env.KAFKA_SASL_USERNAME && !env.KAFKA_SASL_PASSWORD) {
    ctx.addIssue({ code: "custom", path: ["KAFKA_SASL_PASSWORD"], message: "is required with KAFKA_SASL_USERNAME" });
  }
  if (env.KAFKA_SASL_PASSWORD && !env.KAFKA_SASL_USERNAME) {
    ctx.addIssue({ code: "custom", path: ["KAFKA_SASL_USERNAME"], message: "is required with KAFKA_SASL_PASSWORD" });
  }
}

const telemetryShape = {
  OTEL_EXPORTER_OTLP_ENDPOINT: z.url({ protocol: /^https?$/ }).optional(),
};

const authShape = {
  AUTH_ISSUER: z.url(),
  AUTH_AUDIENCE: z.string().min(1),
  AUTH_JWKS_URL: z.url({ protocol: /^https?$/ }),
};

type ApiEnv = z.infer<z.ZodObject<typeof authShape & typeof baseShape & { SNS_TOPIC_ARN: typeof snsTopicArn }>>;

function requireApiDependencies(env: ApiEnv, ctx: z.RefinementCtx) {
  // Signing keys fetched over plain HTTP could be swapped in transit, and every token would then be forgeable.
  if (env.NODE_ENV === "production" && new URL(env.AUTH_JWKS_URL).protocol !== "https:") {
    ctx.addIssue({ code: "custom", path: ["AUTH_JWKS_URL"], message: "must use https in production" });
  }
  requireSnsInProduction(env, ctx);
}

function requireSnsInProduction(env: { NODE_ENV: string; SNS_TOPIC_ARN?: string | undefined }, ctx: z.RefinementCtx) {
  if (env.NODE_ENV === "production" && !env.SNS_TOPIC_ARN) {
    ctx.addIssue({ code: "custom", path: ["SNS_TOPIC_ARN"], message: "is required in production" });
  }
}

const deliveryShape = {
  ...baseShape,
  SNS_TOPIC_ARN: snsTopicArn,
  DELIVERY_LEASE_SECONDS: positiveInt.default(300),
  DELIVERY_SEND_TIMEOUT_MS: positiveInt.default(10_000),
  DELIVERY_MAX_ATTEMPTS: positiveInt.default(5),
  DELIVERY_CONCURRENCY: positiveInt.max(100).default(8),
  DELIVERY_PAGE_SIZE: positiveInt.max(1000).default(500),
  DELIVERY_RATE_LIMIT: positiveInt.optional(),
  DELIVERY_RATE_WINDOW_SECONDS: positiveInt.default(3600),
  REDIS_URL: z.url({ protocol: /^rediss?$/ }).optional(),
};

type DeliveryEnv = z.infer<z.ZodObject<typeof deliveryShape>>;

function requireDeliveryDependencies(env: DeliveryEnv, ctx: z.RefinementCtx) {
  if (env.DELIVERY_RATE_LIMIT !== undefined && !env.REDIS_URL) {
    ctx.addIssue({ code: "custom", path: ["REDIS_URL"], message: "is required when DELIVERY_RATE_LIMIT is set" });
  }
  // A send still running when the lease expires could be repeated by the worker that takes the delivery over.
  if (env.DELIVERY_SEND_TIMEOUT_MS >= env.DELIVERY_LEASE_SECONDS * 1000) {
    ctx.addIssue({
      code: "custom",
      path: ["DELIVERY_SEND_TIMEOUT_MS"],
      message: "must be shorter than DELIVERY_LEASE_SECONDS",
    });
  }
  requireSnsInProduction(env, ctx);
}

const apiSchema = z
  .object({
    ...baseShape,
    ...telemetryShape,
    ...authShape,
    PORT: z.coerce.number().int().min(1).max(65535).default(3002),
    SNS_TOPIC_ARN: snsTopicArn,
    VERIFICATION_SECRET: z.string().min(32, "must be at least 32 characters"),
    SUBSCRIPTION_LIMIT: positiveInt.max(1000).default(20),
  })
  .superRefine(requireDatabaseTlsInProduction)
  .superRefine(requireApiDependencies);

const relaySchema = z
  .object({
    ...baseShape,
    ...kafkaShape,
    ...telemetryShape,
    OUTBOX_BATCH_SIZE: positiveInt.max(1000).default(100),
    OUTBOX_POLL_INTERVAL_MS: positiveInt.default(1000),
    OUTBOX_MAX_BACKOFF_MS: positiveInt.default(30_000),
  })
  .superRefine(requireDatabaseTlsInProduction)
  .superRefine(requireBothCredentials);

const deliverySchema = z
  .object(deliveryShape)
  .superRefine(requireDatabaseTlsInProduction)
  .superRefine(requireDeliveryDependencies);

const pruneSchema = z
  .object({
    ...baseShape,
    OUTBOX_RETENTION_DAYS: positiveInt.default(7),
    // A replayed event is delivered again once its records are gone, so this must outlast every queue and topic.
    DELIVERY_RETENTION_DAYS: positiveInt.default(30),
    PRUNE_BATCH_SIZE: positiveInt.max(10_000).default(1000),
  })
  .superRefine(requireDatabaseTlsInProduction);

const consumerSchema = z
  .object({
    ...deliveryShape,
    ...kafkaShape,
    ...telemetryShape,
    KAFKA_GROUP_ID: z.string().default("notification-delivery"),
  })
  .superRefine(requireDatabaseTlsInProduction)
  .superRefine(requireDeliveryDependencies)
  .superRefine(requireBothCredentials);

export type DatabaseConfig = {
  url: string;
  poolMax: number;
  /** Verifies the server certificate and host name, against `caFile` when set and the system CAs otherwise. */
  tls: { caFile: string | undefined } | undefined;
  statementTimeoutMs: number;
  idleInTransactionTimeoutMs: number;
};
export type LogLevel = z.infer<typeof baseShape.LOG_LEVEL>;
export type KafkaConfig = {
  brokers: string[];
  clientId: string;
  /** SASL/SCRAM-SHA-512 over TLS when set, plaintext otherwise. */
  credentials: { username: string; password: string } | undefined;
};
export type TelemetryConfig = { otlpEndpoint: string | undefined };
export type AuthConfig = { issuer: string; audience: string; jwksUrl: string };

type BaseConfig = {
  environment: "development" | "test" | "production";
  logLevel: LogLevel;
  database: DatabaseConfig;
};

export type ApiConfig = BaseConfig & {
  port: number;
  telemetry: TelemetryConfig;
  auth: AuthConfig;
  snsTopicArn: string | undefined;
  verification: { secret: string };
  subscriptionLimit: number;
};

export type RelayConfig = BaseConfig & {
  kafka: KafkaConfig;
  telemetry: TelemetryConfig;
  outbox: { batchSize: number; pollIntervalMs: number; maxBackoffMs: number };
};

export type DeliveryConfig = BaseConfig & {
  snsTopicArn: string | undefined;
  delivery: {
    leaseSeconds: number;
    sendTimeoutMs: number;
    maxAttempts: number;
    concurrency: number;
    pageSize: number;
  };
  rateLimit: { redisUrl: string; limit: number; windowSeconds: number } | undefined;
};

export type PruneConfig = BaseConfig & {
  retention: { outboxDays: number; deliveryDays: number; batchSize: number };
};

export type ConsumerConfig = DeliveryConfig & {
  kafka: KafkaConfig & { groupId: string };
  telemetry: TelemetryConfig;
};

export function loadApiConfig(env: NodeJS.ProcessEnv = process.env): ApiConfig {
  const parsed = parse(apiSchema, env);
  return {
    ...toBase(parsed),
    port: parsed.PORT,
    telemetry: toTelemetry(parsed),
    auth: { issuer: parsed.AUTH_ISSUER, audience: parsed.AUTH_AUDIENCE, jwksUrl: parsed.AUTH_JWKS_URL },
    snsTopicArn: parsed.SNS_TOPIC_ARN,
    verification: { secret: parsed.VERIFICATION_SECRET },
    subscriptionLimit: parsed.SUBSCRIPTION_LIMIT,
  };
}

export function loadRelayConfig(env: NodeJS.ProcessEnv = process.env): RelayConfig {
  const parsed = parse(relaySchema, env);
  return {
    ...toBase(parsed),
    kafka: toKafka(parsed),
    telemetry: toTelemetry(parsed),
    outbox: {
      batchSize: parsed.OUTBOX_BATCH_SIZE,
      pollIntervalMs: parsed.OUTBOX_POLL_INTERVAL_MS,
      maxBackoffMs: parsed.OUTBOX_MAX_BACKOFF_MS,
    },
  };
}

export function loadDeliveryConfig(env: NodeJS.ProcessEnv = process.env): DeliveryConfig {
  return toDelivery(parse(deliverySchema, env));
}

export function loadConsumerConfig(env: NodeJS.ProcessEnv = process.env): ConsumerConfig {
  const parsed = parse(consumerSchema, env);
  return {
    ...toDelivery(parsed),
    kafka: { ...toKafka(parsed), groupId: parsed.KAFKA_GROUP_ID },
    telemetry: toTelemetry(parsed),
  };
}

export function loadPruneConfig(env: NodeJS.ProcessEnv = process.env): PruneConfig {
  const parsed = parse(pruneSchema, env);
  return {
    ...toBase(parsed),
    retention: {
      outboxDays: parsed.OUTBOX_RETENTION_DAYS,
      deliveryDays: parsed.DELIVERY_RETENTION_DAYS,
      batchSize: parsed.PRUNE_BATCH_SIZE,
    },
  };
}

function parse<T extends z.ZodType>(schema: T, env: NodeJS.ProcessEnv): z.infer<T> {
  const present = Object.fromEntries(Object.entries(env).filter(([, value]) => value?.trim()));
  const result = schema.safeParse(present);
  if (!result.success) throw new ConfigError(`Invalid environment\n${z.prettifyError(result.error)}`);
  return result.data;
}

function databaseTls(env: BaseEnv): "disable" | "verify-full" {
  return env.DATABASE_TLS ?? (env.NODE_ENV === "production" ? "verify-full" : "disable");
}

function toBase(env: BaseEnv): BaseConfig {
  return {
    environment: env.NODE_ENV,
    logLevel: env.LOG_LEVEL,
    database: {
      url: env.DATABASE_URL,
      poolMax: env.DATABASE_POOL_MAX,
      tls: databaseTls(env) === "verify-full" ? { caFile: env.DATABASE_CA_FILE } : undefined,
      statementTimeoutMs: env.DATABASE_STATEMENT_TIMEOUT_MS,
      idleInTransactionTimeoutMs: env.DATABASE_IDLE_IN_TRANSACTION_TIMEOUT_MS,
    },
  };
}

function toKafka(env: KafkaEnv): KafkaConfig {
  const { KAFKA_SASL_USERNAME: username, KAFKA_SASL_PASSWORD: password } = env;
  return {
    brokers: env.KAFKA_BROKERS,
    clientId: env.KAFKA_CLIENT_ID,
    credentials: username && password ? { username, password } : undefined,
  };
}

function toTelemetry(env: z.infer<z.ZodObject<typeof telemetryShape>>): TelemetryConfig {
  return { otlpEndpoint: env.OTEL_EXPORTER_OTLP_ENDPOINT };
}

function toDelivery(env: DeliveryEnv): DeliveryConfig {
  return {
    ...toBase(env),
    snsTopicArn: env.SNS_TOPIC_ARN,
    delivery: {
      leaseSeconds: env.DELIVERY_LEASE_SECONDS,
      sendTimeoutMs: env.DELIVERY_SEND_TIMEOUT_MS,
      maxAttempts: env.DELIVERY_MAX_ATTEMPTS,
      concurrency: env.DELIVERY_CONCURRENCY,
      pageSize: env.DELIVERY_PAGE_SIZE,
    },
    rateLimit:
      env.DELIVERY_RATE_LIMIT !== undefined && env.REDIS_URL
        ? { redisUrl: env.REDIS_URL, limit: env.DELIVERY_RATE_LIMIT, windowSeconds: env.DELIVERY_RATE_WINDOW_SECONDS }
        : undefined,
  };
}
