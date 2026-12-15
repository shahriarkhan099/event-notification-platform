import { SecretsManagerClient } from "@aws-sdk/client-secrets-manager";
import { loadDeliveryConfig } from "../infrastructure/config.js";
import { createLogger } from "../infrastructure/logger.js";
import { resolveSecretUrls } from "../infrastructure/secrets.js";
import { EmfMetrics } from "../infrastructure/telemetry/emf-metrics.js";
import { createSqsHandler } from "../interfaces/lambda/sqs-handler.js";
import { createDelivery } from "./delivery.js";

const service = "notification-delivery";
const config = loadDeliveryConfig(await resolveSecretUrls(process.env, new SecretsManagerClient({})));
const logger = createLogger({ service, level: config.logLevel });
const metrics = new EmfMetrics({ namespace: "NotificationPlatform", serviceName: service });

// Built once per container so warm invocations reuse the database pool.
export const handler = createSqsHandler(createDelivery(config, logger, metrics).deliver, logger);
