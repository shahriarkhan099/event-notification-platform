import type { Server } from "node:http";
import { SNSClient } from "@aws-sdk/client-sns";
import { subscriptionService } from "../application/subscriptions.js";
import { remoteKeys, tokenVerifier } from "../infrastructure/auth/token-verifier.js";
import { HmacCodeHasher } from "../infrastructure/auth/verification-codes.js";
import { loadApiConfig } from "../infrastructure/config.js";
import { createShutdownHandler, onShutdownSignal } from "../infrastructure/lifecycle.js";
import { createLogger } from "../infrastructure/logger.js";
import { LogNotifier } from "../infrastructure/notifiers/log-notifier.js";
import { SnsNotifier } from "../infrastructure/notifiers/sns-notifier.js";
import { createPrismaClient } from "../infrastructure/prisma/client.js";
import { PrismaSubscriptionRepository } from "../infrastructure/prisma/subscription-repository.js";
import { createTelemetry } from "../infrastructure/telemetry/otel.js";
import { createApp } from "../interfaces/http/app.js";

const service = "notification-api";
const config = loadApiConfig();
const logger = createLogger({ service, level: config.logLevel });
const telemetry = createTelemetry(service, config.telemetry);
const db = createPrismaClient(config.database);

const app = createApp({
  subscriptions: subscriptionService({
    repository: new PrismaSubscriptionRepository(db),
    codes: new HmacCodeHasher(config.verification.secret),
    sender: config.snsTopicArn ? new SnsNotifier(new SNSClient({}), config.snsTopicArn) : new LogNotifier(logger),
    limitPerUser: config.subscriptionLimit,
  }),
  verifyToken: tokenVerifier(config.auth, remoteKeys(config.auth.jwksUrl)),
  readiness: async () => {
    await db.$queryRaw`SELECT 1`;
  },
  metrics: telemetry.metrics,
  logger,
});

const server = app.listen(config.port, (error) => {
  if (error) {
    logger.fatal({ err: error }, "failed to start");
    process.exit(1);
  }
  logger.info({ port: config.port }, "listening");
});
// A load balancer reuses idle connections for up to 60 seconds, so Node must not close them first.
server.keepAliveTimeout = 65_000;
server.headersTimeout = 66_000;

onShutdownSignal(
  createShutdownHandler(
    async () => {
      await closeServer(server);
      await db.$disconnect();
      await telemetry.shutdown();
    },
    { logger },
  ),
);

function closeServer(target: Server): Promise<void> {
  return new Promise((resolve, reject) => {
    target.close((error) => (error ? reject(error) : resolve()));
  });
}
