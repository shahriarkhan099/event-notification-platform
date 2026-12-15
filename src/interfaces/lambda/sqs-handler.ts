import type { SQSBatchItemFailure, SQSBatchResponse, SQSEvent, SQSRecord } from "aws-lambda";
import type { DeliverOrder } from "../../application/deliver-order.js";
import type { Logger } from "../../application/ports.js";
import { readOrderEvent } from "../../domain/order-events.js";
import { traceProcess } from "../../shared/tracing.js";
import { logDelivery } from "../delivery-log.js";

/**
 * The pipe puts the CloudEvent itself in the message body, grouped by order on a FIFO queue.
 * Only records that need another receive are reported; malformed ones end up in the dead-letter queue for inspection.
 * Once a record fails, every later record of its group in the batch is reported too, so an order's events are never
 * notified out of order.
 */
export function createSqsHandler(deliver: DeliverOrder, logger: Logger) {
  async function handle(record: SQSRecord, log: Logger): Promise<boolean> {
    const message = readOrderEvent(record.body);
    if (message.kind === "ignored") {
      log.debug({ type: message.type }, "ignored order event");
      return true;
    }
    if (message.kind === "malformed") {
      log.warn({ reason: message.reason }, "malformed order event");
      return false;
    }

    const { event: order } = message;
    try {
      await traceProcess(order, { system: "aws_sqs", destination: queueName(record.eventSourceARN) }, async () => {
        logDelivery(log, order, await deliver(order));
      });
      return true;
    } catch (error) {
      log.error({ err: error, type: order.type }, "order event delivery incomplete");
      return false;
    }
  }

  return async (event: SQSEvent): Promise<SQSBatchResponse> => {
    const batchItemFailures: SQSBatchItemFailure[] = [];
    const failedGroups = new Set<string>();

    for (const record of event.Records) {
      // A standard queue has no groups, so each record stands alone there.
      const group = record.attributes.MessageGroupId ?? record.messageId;
      const log = logger.child({ messageId: record.messageId, messageGroupId: group });

      if (failedGroups.has(group)) {
        log.info("held back behind a failed event of the same order");
        batchItemFailures.push({ itemIdentifier: record.messageId });
      } else if (!(await handle(record, log))) {
        failedGroups.add(group);
        batchItemFailures.push({ itemIdentifier: record.messageId });
      }
    }

    return { batchItemFailures };
  };
}

/** The queue name is the last part of its ARN. */
function queueName(arn: string): string {
  return arn.slice(arn.lastIndexOf(":") + 1);
}
