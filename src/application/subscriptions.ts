import { parseNewSubscription, type Subscription } from "../domain/subscription.js";
import type { CodeHasher, PageRequest, SubscriptionRepository, VerificationSender } from "./ports.js";

/** A code proves the subscriber holds the address. Short lived, few guesses, and at most one new code a minute. */
export const VERIFICATION = { ttlSeconds: 15 * 60, cooldownSeconds: 60, maxAttempts: 5, sendTimeoutMs: 5_000 };

export class SubscriptionLimitError extends Error {
  override readonly name = "SubscriptionLimitError";

  constructor(readonly limit: number) {
    super(`a user may have at most ${limit} subscriptions`);
  }
}

export class SubscriptionNotFoundError extends Error {
  override readonly name = "SubscriptionNotFoundError";
}

export class IncorrectCodeError extends Error {
  override readonly name = "IncorrectCodeError";
}

/** The code expired, was guessed too often, or was never sent. Subscribing again issues a new one. */
export class NoActiveCodeError extends Error {
  override readonly name = "NoActiveCodeError";
}

export type SubscriptionServiceOptions = {
  repository: SubscriptionRepository;
  codes: CodeHasher;
  sender: VerificationSender;
  limitPerUser: number;
};

export type SubscriptionService = ReturnType<typeof subscriptionService>;

/** Every operation acts for one user, so a caller only ever sees and changes their own subscriptions. */
export function subscriptionService({ repository, codes, sender, limitPerUser }: SubscriptionServiceOptions) {
  // A failed send drops the code, so the caller can subscribe again for a new one without waiting out the cooldown.
  async function sendCode(subscription: Subscription): Promise<void> {
    const code = codes.generate();
    const hash = codes.hash(subscription.id, code);
    const { ttlSeconds, cooldownSeconds } = VERIFICATION;
    if (!(await repository.storeCode(subscription.id, { hash, ttlSeconds, cooldownSeconds }))) return;
    try {
      await sender.sendCode(subscription, code, AbortSignal.timeout(VERIFICATION.sendTimeoutMs));
    } catch (error) {
      await repository.discardCode(subscription.id);
      throw error;
    }
  }

  return {
    /** Subscribing again to a pending subscription sends a new code. */
    async create(userId: string, input: unknown) {
      const result = await repository.create(parseNewSubscription(userId, input), limitPerUser);
      if (result.subscription.status === "pending") await sendCode(result.subscription);
      return result;
    },

    list: (userId: string, topic: string | undefined, page: PageRequest) => repository.list({ userId, topic }, page),

    delete: (userId: string, id: string) => repository.delete(id, userId),

    async verify(userId: string, id: string, code: string): Promise<Subscription> {
      const attempt = await repository.useAttempt(id, userId, VERIFICATION.maxAttempts);
      if (attempt.status === "not_found") throw new SubscriptionNotFoundError();
      if (attempt.status === "no_code") throw new NoActiveCodeError();
      if (attempt.status === "attempted" && !codes.matches(id, code, attempt.codeHash)) throw new IncorrectCodeError();

      const subscription = await repository.activate(id, userId);
      if (!subscription) throw new SubscriptionNotFoundError();
      return subscription;
    },
  };
}
