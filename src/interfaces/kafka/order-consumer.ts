import type { KafkaJS } from "@confluentinc/kafka-javascript";
import type { DeliverOrder } from "../../application/deliver-order.js";
import type { Logger } from "../../application/ports.js";
import { readOrderEvent } from "../../domain/order-events.js";
import { traceProcess } from "../../shared/tracing.js";
import { logDelivery } from "../delivery-log.js";
import { withBackoff } from "./backoff.js";

type Consumer = Pick<KafkaJS.Consumer, "connect" | "subscribe" | "run">;

export async function startOrderConsumer(
  consumer: Consumer,
  topic: string,
  deliver: DeliverOrder,
  logger: Logger,
): Promise<void> {
  await consumer.connect();
  await consumer.subscribe({ topics: [topic] });
  await consumer.run({ eachMessage: withBackoff((payload) => handleOrderMessage(payload, deliver, logger)) });
}

/** Throws when delivery is incomplete, so the offset is not committed and the event is redelivered. */
export async function handleOrderMessage(
  { topic, partition, message }: Pick<KafkaJS.EachMessagePayload, "topic" | "partition" | "message">,
  deliver: DeliverOrder,
  logger: Logger,
): Promise<void> {
  const log = logger.child({ topic, partition, offset: message.offset });
  const read = readOrderEvent(message.value?.toString("utf8") ?? "");

  switch (read.kind) {
    case "ignored":
      log.debug({ type: read.type }, "ignored order event");
      return;
    case "malformed":
      log.warn({ reason: read.reason }, "dropped malformed order event");
      return;
    case "order": {
      const { event } = read;
      await traceProcess(event, { system: "kafka", destination: topic }, async () => {
        logDelivery(log, event, await deliver(event));
      });
    }
  }
}
