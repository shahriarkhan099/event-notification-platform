import type { Logger, Notifier, VerificationSender } from "../../application/ports.js";
import type { OrderEvent } from "../../domain/order-events.js";
import type { Subscription } from "../../domain/subscription.js";

/** Local stand-in for SNS. Production config refuses to start without a topic ARN, so codes are only logged locally. */
export class LogNotifier implements Notifier, VerificationSender {
  constructor(private readonly logger: Logger) {}

  send(subscription: Subscription, event: OrderEvent): Promise<void> {
    this.logger.info(
      {
        subscriptionId: subscription.id,
        channel: subscription.channel,
        eventId: event.id,
        eventType: event.type,
        orderId: event.data.orderId,
      },
      "notification sent",
    );
    return Promise.resolve();
  }

  sendCode(subscription: Subscription, code: string): Promise<void> {
    this.logger.info(
      { subscriptionId: subscription.id, channel: subscription.channel, code },
      "verification code sent",
    );
    return Promise.resolve();
  }
}
