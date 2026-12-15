import express, { type Express } from "express";
import { pinoHttp } from "pino-http";
import type { TokenVerifier } from "../../application/identity.js";
import type { Logger, Metrics } from "../../application/ports.js";
import type { SubscriptionService } from "../../application/subscriptions.js";
import { authenticate } from "./authenticate.js";
import { errorHandler, notFound } from "./errors.js";
import { healthRoutes } from "./health-routes.js";
import { requestId } from "./request-id.js";
import { requestTelemetry } from "./request-telemetry.js";
import { subscriptionRoutes } from "./subscription-routes.js";

export type AppDependencies = {
  subscriptions: SubscriptionService;
  verifyToken: TokenVerifier;
  readiness: () => Promise<void>;
  metrics: Metrics;
  logger: Logger;
};

export function createApp({ subscriptions, verifyToken, readiness, metrics, logger }: AppDependencies): Express {
  const app = express();
  app.disable("x-powered-by");

  app.use(healthRoutes(readiness, logger));
  app.use(requestTelemetry(metrics));
  app.use(pinoHttp({ logger, genReqId: requestId }));

  // Everything past the health checks needs a valid token, so a new route is protected by default.
  app.use(authenticate(verifyToken));
  app.use(subscriptionRoutes(subscriptions));

  app.use(notFound);
  app.use(errorHandler);
  return app;
}
