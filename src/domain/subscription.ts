import { z } from "zod";
import { ORDER_EVENT_TYPES } from "./order-events.js";

export const SUBSCRIPTION_CREATED = "subscription.created";
export const SUBSCRIPTION_DELETED = "subscription.deleted";
export const SUBSCRIPTION_VERIFIED = "subscription.verified";

export type Channel = "email" | "sms";

/** Only active subscriptions are notified. A new one stays pending until its owner proves they hold the address. */
export type SubscriptionStatus = "pending" | "active";

export type NewSubscription = {
  userId: string;
  channel: Channel;
  address: string;
  topic: string;
};

export type Subscription = NewSubscription & {
  id: string;
  status: SubscriptionStatus;
  createdAt: Date;
};

export type ValidationIssue = { path: string[]; message: string };

export class InvalidSubscriptionError extends Error {
  override readonly name = "InvalidSubscriptionError";

  constructor(readonly issues: ValidationIssue[]) {
    super(issues.map((issue) => `${issue.path.join(".") || "subscription"}: ${issue.message}`).join("; "));
  }
}

const E164_PHONE = /^\+[1-9]\d{6,14}$/;

/** The order event a subscription listens for. */
export const topicSchema = z.enum(ORDER_EVENT_TYPES, { error: `must be one of ${ORDER_EVENT_TYPES.join(", ")}` });

const topic = z.string().trim().pipe(topicSchema);

const subscriptionRequestSchema = z.discriminatedUnion(
  "channel",
  [
    z.object({
      channel: z.literal("email"),
      address: z.string().trim().toLowerCase().pipe(z.email().max(254)),
      topic,
    }),
    z.object({
      channel: z.literal("sms"),
      address: z.string().trim().regex(E164_PHONE, "must be an E.164 phone number"),
      topic,
    }),
  ],
  // Despite zod's typing, this map also sees a body that is not an object, which keeps its default message.
  { error: (issue: { code: string }) => (issue.code === "invalid_union" ? "must be email or sms" : undefined) },
);

/** Validates where and what to notify. Who is subscribing comes from their credentials, never from the request. */
export function parseNewSubscription(userId: string, input: unknown): NewSubscription {
  const result = subscriptionRequestSchema.safeParse(input);
  if (result.success) return { userId, ...result.data };
  throw new InvalidSubscriptionError(
    result.error.issues.map((issue) => ({ path: issue.path.map(String), message: issue.message })),
  );
}
