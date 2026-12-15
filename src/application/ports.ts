import type { OrderEvent } from "../domain/order-events.js";
import type { NewSubscription, Subscription, SubscriptionStatus } from "../domain/subscription.js";

/** Structured logging. pino is the implementation, and its interface is the contract. */
export type { Logger } from "pino";

export type Page<T> = { items: T[]; nextCursor: string | null };

export type PageRequest = { limit: number; after?: string | undefined };

export type SubscriptionFilter = {
  userId: string;
  topic?: string | undefined;
  status?: SubscriptionStatus | undefined;
};

/** A hashed verification code and how long it stays usable. */
export type CodeToStore = { hash: string; ttlSeconds: number; cooldownSeconds: number };

export type VerificationAttempt =
  | { status: "not_found" | "active" | "no_code" }
  /** One attempt was used up on the stored code, whose hash is returned for comparison. */
  | { status: "attempted"; codeHash: string };

export interface SubscriptionRepository {
  /**
   * Returns the existing row when the same identity was already subscribed. A new subscription starts pending, unless
   * the user already verified the same address on another one. Throws SubscriptionLimitError when the user already
   * has `limit` subscriptions, counted under a per-user lock so concurrent requests cannot exceed it.
   */
  create(input: NewSubscription, limit: number): Promise<{ subscription: Subscription; created: boolean }>;
  list(filter: SubscriptionFilter, page: PageRequest): Promise<Page<Subscription>>;
  /**
   * Deletes one of the user's subscriptions and stores its subscription.deleted event in one transaction.
   * Returns false, and changes nothing, when the user has no subscription with that id.
   */
  delete(id: string, userId: string): Promise<boolean>;
  /**
   * Replaces the code of a pending subscription. Returns false, and keeps the old code, when it was issued less than
   * `cooldownSeconds` ago or the subscription is not pending.
   */
  storeCode(subscriptionId: string, code: CodeToStore): Promise<boolean>;
  discardCode(subscriptionId: string): Promise<void>;
  /** Uses one attempt on the code of the user's pending subscription, unless it has expired or has none left. */
  useAttempt(id: string, userId: string, maxAttempts: number): Promise<VerificationAttempt>;
  /**
   * Activates the user's subscription, drops its code and stores its subscription.verified event in one transaction.
   * An active subscription is returned unchanged; a missing one as null.
   */
  activate(id: string, userId: string): Promise<Subscription | null>;
}

/** Identifies one notification: the event, by CloudEvents `source` and `id`, and the subscription it goes to. */
export type DeliveryKey = { eventSource: string; eventId: string; subscriptionId: string };

/** A claim on a delivery. `attempt` is the fencing token: only the holder of the latest attempt may settle the row. */
export type Lease = DeliveryKey & { attempt: number };

export type ClaimResult =
  { status: "claimed"; lease: Lease } | { status: "sent" | "suppressed" | "failed" | "in_flight" };

/**
 * Durable record of one notification per (event, subscription). Claims are leases, so a crashed worker cannot block a
 * retry forever. Every change after the claim names its lease and returns false, changing nothing, when the lease was
 * lost: it expired and another worker claimed the delivery, or the delivery is already settled.
 */
export interface DeliveryLedger {
  claim(key: DeliveryKey): Promise<ClaimResult>;
  markSent(lease: Lease): Promise<boolean>;
  markSuppressed(lease: Lease): Promise<boolean>;
  markFailed(lease: Lease, error: string): Promise<boolean>;
  release(lease: Lease, error: string): Promise<boolean>;
}

/** Sends must give up when `signal` aborts, so a stuck provider cannot outlive the delivery lease. */
export interface Notifier {
  send(subscription: Subscription, event: OrderEvent, signal: AbortSignal): Promise<void>;
}

export interface VerificationSender {
  sendCode(subscription: Subscription, code: string, signal: AbortSignal): Promise<void>;
}

export interface CodeHasher {
  generate(): string;
  hash(subscriptionId: string, code: string): string;
  matches(subscriptionId: string, code: string, hash: string): boolean;
}

export interface RateLimiter {
  tryAcquire(key: string): Promise<boolean>;
}

export type ParkedEvent = { id: string; aggregateId: string; type: string; error: string };

export type RelayBatch = { published: number; parked: ParkedEvent[] };

export type OutboxBacklog = {
  /** Age of the oldest row still waiting to be published, or 0 when none is waiting. */
  oldestAgeSeconds: number;
  parked: number;
};

export interface OutboxRelay {
  /**
   * Publishes up to `limit` rows in order. A row the broker can never accept is parked instead, so it does not block
   * the rows behind it; later rows of the same aggregate wait until it is requeued.
   */
  publishBatch(limit: number): Promise<RelayBatch>;
  backlog(): Promise<OutboxBacklog>;
}

/** Records kept only for a retention period, such as published outbox rows. */
export interface ExpiringRecords {
  /** Deletes up to `limit` records older than `cutoff` and returns how many it deleted. */
  deleteBatch(cutoff: Date, limit: number): Promise<number>;
}

export type OutboundMessage = {
  key: string;
  value: string;
  headers?: Record<string, string>;
};

/** The broker rejected the message itself, so sending it again can never succeed. */
export class UnpublishableMessageError extends Error {
  override readonly name = "UnpublishableMessageError";
}

export interface EventPublisher {
  /** Throws UnpublishableMessageError when a message can never be accepted, and any other error for a retriable fault. */
  publish(topic: string, messages: OutboundMessage[]): Promise<void>;
}

export type MetricAttributes = Readonly<Record<string, string>>;

export interface Metrics {
  count(name: string, value: number, attributes?: MetricAttributes): void;
  duration(name: string, seconds: number, attributes?: MetricAttributes): void;
  /** The latest value of something that goes up and down, such as a backlog. */
  gauge(name: string, value: number, attributes?: MetricAttributes): void;
}
