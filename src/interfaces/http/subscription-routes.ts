import express, { Router } from "express";
import { z } from "zod";
import { SubscriptionNotFoundError, type SubscriptionService } from "../../application/subscriptions.js";
import { topicSchema, type Subscription } from "../../domain/subscription.js";
import { callerOf } from "./authenticate.js";
import { parseBody, parseQuery } from "./errors.js";
import { sendProblem } from "./problem.js";

const listQuery = z.object({
  topic: topicSchema.optional(),
  limit: z.coerce.number().int().min(1).max(100).default(50),
  cursor: z.uuid({ error: "must be the nextCursor of an earlier page" }).optional(),
});
const subscriptionId = z.uuid();
const verificationBody = z.object({ code: z.string().regex(/^\d{6}$/, "must be the 6 digit code that was sent") });
const json = express.json({ limit: "16kb" });

export function subscriptionRoutes(subscriptions: SubscriptionService): Router {
  const router = Router();

  router.post("/subscriptions", json, async (req, res) => {
    const { subscription, created } = await subscriptions.create(callerOf(req).id, req.body);
    res.status(created ? 201 : 200).json(toResponse(subscription));
  });

  router.get("/subscriptions", async (req, res) => {
    const { topic, limit, cursor } = parseQuery(listQuery, req);
    const page = await subscriptions.list(callerOf(req).id, topic, { limit, after: cursor });
    res.json({ items: page.items.map(toResponse), nextCursor: page.nextCursor });
  });

  // Another user's subscription is reported as missing, so subscription ids cannot be probed.
  router.delete("/subscriptions/:id", async (req, res) => {
    const id = subscriptionId.safeParse(req.params.id);
    const deleted = id.success && (await subscriptions.delete(callerOf(req).id, id.data));
    if (deleted) res.status(204).end();
    else sendProblem(res, 404);
  });

  router.post("/subscriptions/:id/verification", json, async (req, res) => {
    const id = subscriptionId.safeParse(req.params.id);
    if (!id.success) throw new SubscriptionNotFoundError();
    const { code } = parseBody(verificationBody, req);
    res.json(toResponse(await subscriptions.verify(callerOf(req).id, id.data, code)));
  });

  return router;
}

function toResponse(subscription: Subscription) {
  return {
    id: subscription.id,
    userId: subscription.userId,
    channel: subscription.channel,
    address: subscription.address,
    topic: subscription.topic,
    status: subscription.status,
    createdAt: subscription.createdAt.toISOString(),
  };
}
