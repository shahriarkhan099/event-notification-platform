import type {
  ClaimResult,
  CodeToStore,
  DeliveryKey,
  DeliveryLedger,
  Lease,
  MetricAttributes,
  Metrics,
  Notifier,
  Page,
  PageRequest,
  RateLimiter,
  SubscriptionFilter,
  SubscriptionRepository,
  VerificationAttempt,
  VerificationSender,
} from "../../src/application/ports.js";
import { SubscriptionLimitError } from "../../src/application/subscriptions.js";
import type { OrderEvent } from "../../src/domain/order-events.js";
import type { NewSubscription, Subscription } from "../../src/domain/subscription.js";

type StoredCode = { hash: string; attempts: number; issuedAt: number; expiresAt: number };

export class InMemorySubscriptions implements SubscriptionRepository {
  readonly codes = new Map<string, StoredCode>();
  now = Date.now;

  constructor(readonly rows: Subscription[] = []) {}

  create(input: NewSubscription, limit: number): Promise<{ subscription: Subscription; created: boolean }> {
    const same = (row: Subscription) =>
      row.userId === input.userId && row.channel === input.channel && row.address === input.address;
    const existing = this.rows.find((row) => same(row) && row.topic === input.topic);
    if (existing) return Promise.resolve({ subscription: existing, created: false });
    if (this.rows.filter((row) => row.userId === input.userId).length >= limit) {
      return Promise.reject(new SubscriptionLimitError(limit));
    }
    const status = this.rows.some((row) => same(row) && row.status === "active") ? "active" : "pending";
    const subscription = { ...input, id: `sub-${this.rows.length + 1}`, status, createdAt: new Date() } as const;
    this.rows.push(subscription);
    return Promise.resolve({ subscription, created: true });
  }

  list({ userId, topic, status }: SubscriptionFilter, { limit, after }: PageRequest): Promise<Page<Subscription>> {
    const matching = this.rows
      .filter(
        (row) =>
          row.userId === userId &&
          (topic === undefined || row.topic === topic) &&
          (status === undefined || row.status === status) &&
          (after === undefined || row.id > after),
      )
      .sort((a, b) => a.id.localeCompare(b.id));
    const items = matching.slice(0, limit);
    return Promise.resolve({ items, nextCursor: matching.length > limit ? (items.at(-1)?.id ?? null) : null });
  }

  delete(id: string, userId: string): Promise<boolean> {
    const index = this.rows.findIndex((row) => row.id === id && row.userId === userId);
    if (index >= 0) this.rows.splice(index, 1);
    return Promise.resolve(index >= 0);
  }

  storeCode(subscriptionId: string, { hash, ttlSeconds, cooldownSeconds }: CodeToStore): Promise<boolean> {
    const pending = this.rows.some((row) => row.id === subscriptionId && row.status === "pending");
    const current = this.codes.get(subscriptionId);
    if (!pending || (current && current.issuedAt > this.now() - cooldownSeconds * 1000)) return Promise.resolve(false);
    this.codes.set(subscriptionId, {
      hash,
      attempts: 0,
      issuedAt: this.now(),
      expiresAt: this.now() + ttlSeconds * 1000,
    });
    return Promise.resolve(true);
  }

  discardCode(subscriptionId: string): Promise<void> {
    this.codes.delete(subscriptionId);
    return Promise.resolve();
  }

  useAttempt(id: string, userId: string, maxAttempts: number): Promise<VerificationAttempt> {
    const row = this.rows.find((candidate) => candidate.id === id && candidate.userId === userId);
    if (!row) return Promise.resolve({ status: "not_found" });
    if (row.status === "active") return Promise.resolve({ status: "active" });
    const code = this.codes.get(id);
    if (!code || code.attempts >= maxAttempts || code.expiresAt <= this.now())
      return Promise.resolve({ status: "no_code" });
    code.attempts += 1;
    return Promise.resolve({ status: "attempted", codeHash: code.hash });
  }

  activate(id: string, userId: string): Promise<Subscription | null> {
    const index = this.rows.findIndex((row) => row.id === id && row.userId === userId);
    const row = this.rows[index];
    if (!row) return Promise.resolve(null);
    this.codes.delete(id);
    this.rows[index] = { ...row, status: "active" };
    return Promise.resolve(this.rows[index]);
  }
}

type LedgerRow = {
  status: "pending" | "sent" | "suppressed" | "failed";
  attempts: number;
  leased: boolean;
  lastError?: string;
};

export class InMemoryLedger implements DeliveryLedger {
  readonly rows = new Map<string, LedgerRow>();

  claim(key: DeliveryKey): Promise<ClaimResult> {
    const row = this.row(key);
    if (!row) {
      this.rows.set(keyOf(key), { status: "pending", attempts: 1, leased: true });
      return Promise.resolve({ status: "claimed", lease: { ...key, attempt: 1 } });
    }
    if (row.status !== "pending") return Promise.resolve({ status: row.status });
    if (row.leased) return Promise.resolve({ status: "in_flight" });
    return Promise.resolve({ status: "claimed", lease: this.takeOver(key) });
  }

  /** What another worker does once this lease has expired. */
  takeOver(key: DeliveryKey): Lease {
    const row = this.row(key) ?? assertRow(key);
    row.attempts += 1;
    row.leased = true;
    return { ...key, attempt: row.attempts };
  }

  markSent(lease: Lease): Promise<boolean> {
    return this.settle(lease, { status: "sent" });
  }

  markSuppressed(lease: Lease): Promise<boolean> {
    return this.settle(lease, { status: "suppressed" });
  }

  markFailed(lease: Lease, error: string): Promise<boolean> {
    return this.settle(lease, { status: "failed", lastError: error });
  }

  release(lease: Lease, error: string): Promise<boolean> {
    return this.settle(lease, { lastError: error });
  }

  row(key: DeliveryKey): LedgerRow | undefined {
    return this.rows.get(keyOf(key));
  }

  private settle(lease: Lease, change: Partial<LedgerRow>): Promise<boolean> {
    const row = this.row(lease) ?? assertRow(lease);
    if (row.status !== "pending" || row.attempts !== lease.attempt) return Promise.resolve(false);
    Object.assign(row, change, { leased: false });
    return Promise.resolve(true);
  }
}

function keyOf({ eventSource, eventId, subscriptionId }: DeliveryKey): string {
  return JSON.stringify([eventSource, eventId, subscriptionId]);
}

function assertRow(key: DeliveryKey): never {
  throw new Error(`no delivery row for ${keyOf(key)}`);
}

export function deliveryKey(event: Pick<OrderEvent, "source" | "id">, subscriptionId: string): DeliveryKey {
  return { eventSource: event.source, eventId: event.id, subscriptionId };
}

export class RecordingNotifier implements Notifier {
  readonly sent: { subscriptionId: string; eventId: string; type: string }[] = [];
  readonly signals: AbortSignal[] = [];
  private readonly failing = new Set<string>();

  failFor(subscriptionId: string): void {
    this.failing.add(subscriptionId);
  }

  recover(subscriptionId: string): void {
    this.failing.delete(subscriptionId);
  }

  send(subscription: Subscription, event: OrderEvent, signal: AbortSignal): Promise<void> {
    this.signals.push(signal);
    if (this.failing.has(subscription.id)) return Promise.reject(new Error(`provider rejected ${subscription.id}`));
    this.sent.push({ subscriptionId: subscription.id, eventId: event.id, type: event.type });
    return Promise.resolve();
  }
}

export class RecordingSender implements VerificationSender {
  readonly codes: { subscriptionId: string; code: string }[] = [];
  failure: Error | undefined;

  sendCode(subscription: Subscription, code: string): Promise<void> {
    if (this.failure) return Promise.reject(this.failure);
    this.codes.push({ subscriptionId: subscription.id, code });
    return Promise.resolve();
  }

  lastCode(): string {
    return this.codes.at(-1)?.code ?? "";
  }
}

export class FixedRateLimiter implements RateLimiter {
  constructor(private readonly decision: boolean | Error) {}

  tryAcquire(): Promise<boolean> {
    return this.decision instanceof Error ? Promise.reject(this.decision) : Promise.resolve(this.decision);
  }
}

export type RecordedMetric = {
  kind: "count" | "duration" | "gauge";
  name: string;
  value: number;
  attributes: MetricAttributes;
};

export class RecordingMetrics implements Metrics {
  readonly recorded: RecordedMetric[] = [];

  count(name: string, value: number, attributes: MetricAttributes = {}): void {
    this.recorded.push({ kind: "count", name, value, attributes });
  }

  duration(name: string, seconds: number, attributes: MetricAttributes = {}): void {
    this.recorded.push({ kind: "duration", name, value: seconds, attributes });
  }

  gauge(name: string, value: number, attributes: MetricAttributes = {}): void {
    this.recorded.push({ kind: "gauge", name, value, attributes });
  }
}
