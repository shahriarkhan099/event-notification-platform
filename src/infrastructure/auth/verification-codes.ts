import { createHmac, randomInt, timingSafeEqual } from "node:crypto";
import type { CodeHasher } from "../../application/ports.js";

/**
 * Six digit codes, stored as an HMAC keyed by a secret the database never sees, so a leaked table does not reveal
 * codes that could still be used. Binding the subscription id makes a hash useless for any other subscription.
 */
export class HmacCodeHasher implements CodeHasher {
  constructor(private readonly secret: string) {}

  generate(): string {
    return String(randomInt(1_000_000)).padStart(6, "0");
  }

  hash(subscriptionId: string, code: string): string {
    return createHmac("sha256", this.secret).update(`${subscriptionId}:${code}`).digest("hex");
  }

  matches(subscriptionId: string, code: string, hash: string): boolean {
    const expected = Buffer.from(this.hash(subscriptionId, code), "hex");
    const stored = Buffer.from(hash, "hex");
    return stored.length === expected.length && timingSafeEqual(stored, expected);
  }
}
