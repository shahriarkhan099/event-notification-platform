import { createHash } from "node:crypto";
import { PublishCommand } from "@aws-sdk/client-sns";
import type { Notifier, VerificationSender } from "../../application/ports.js";
import type { OrderEvent } from "../../domain/order-events.js";
import type { Subscription } from "../../domain/subscription.js";

export type SnsPublisher = { send(command: PublishCommand, options: { abortSignal: AbortSignal }): Promise<unknown> };

/**
 * Publishes one message per recipient to the fanout topic. Channel senders (email, SMS) subscribe to the topic
 * with a filter policy on the `channel` attribute, so adding a channel never changes this service. The `messageType`
 * attribute tells an order notification from a verification code.
 */
export class SnsNotifier implements Notifier, VerificationSender {
  constructor(
    private readonly sns: SnsPublisher,
    private readonly topicArn: string,
  ) {}

  async send(subscription: Subscription, event: OrderEvent, signal: AbortSignal): Promise<void> {
    await this.publish(subscription, "notification", signal, {
      deduplicationId: deduplicationId(event, subscription.id),
      eventSource: event.source,
      eventId: event.id,
      eventType: event.type,
      orderId: event.data.orderId,
      sku: event.data.sku,
      qty: event.data.qty,
      ...(event.type === "order.rejected" && { reason: event.data.reason }),
    });
  }

  async sendCode(subscription: Subscription, code: string, signal: AbortSignal): Promise<void> {
    await this.publish(subscription, "verification", signal, { code });
  }

  private async publish(
    subscription: Subscription,
    messageType: "notification" | "verification",
    signal: AbortSignal,
    content: Record<string, unknown>,
  ): Promise<void> {
    await this.sns.send(
      new PublishCommand({
        TopicArn: this.topicArn,
        Message: JSON.stringify({
          messageType,
          subscriptionId: subscription.id,
          customerId: subscription.userId,
          channel: subscription.channel,
          address: subscription.address,
          ...content,
        }),
        MessageAttributes: {
          channel: { DataType: "String", StringValue: subscription.channel },
          messageType: { DataType: "String", StringValue: messageType },
        },
      }),
      { abortSignal: signal },
    );
  }
}

/**
 * The same for every repeat of one notification and different for any other. Hashing the JSON array of its parts
 * keeps it unambiguous whatever characters an event source or id contains, and fixed at 64 hex characters.
 */
export function deduplicationId(event: Pick<OrderEvent, "source" | "id">, subscriptionId: string): string {
  return createHash("sha256")
    .update(JSON.stringify([event.source, event.id, subscriptionId]))
    .digest("hex");
}
