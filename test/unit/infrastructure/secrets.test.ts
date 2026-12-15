import assert from "node:assert/strict";
import { describe, test } from "node:test";
import type { GetSecretValueCommand } from "@aws-sdk/client-secrets-manager";
import { ConfigError } from "../../../src/infrastructure/config.js";
import { resolveSecretUrls, type SecretReader } from "../../../src/infrastructure/secrets.js";

const databaseSecret = "arn:aws:secretsmanager:eu-west-1:123456789012:secret:notifications-db-AbCdEf";
const redisSecret = "arn:aws:secretsmanager:eu-west-1:123456789012:secret:notifications-redis-GhIjKl";
const databaseUrl = "postgresql://delivery:s3cret@db.internal:5432/notifications";
const redisUrl = "rediss://default:s3cret@cache.internal:6379";

function secretReader(secrets: Record<string, string | undefined>, requested: string[] = []): SecretReader {
  return {
    send: (command: GetSecretValueCommand) => {
      const id = command.input.SecretId ?? "";
      requested.push(id);
      return Promise.resolve({ $metadata: {}, SecretString: secrets[id] });
    },
  };
}

const unused: SecretReader = { send: () => assert.fail("Secrets Manager must not be called") };

describe("resolveSecretUrls", () => {
  test("reads each connection string from the secret named by its ARN variable", async () => {
    const requested: string[] = [];
    const env = { DATABASE_SECRET_ARN: databaseSecret, REDIS_SECRET_ARN: redisSecret, LOG_LEVEL: "warn" };

    const resolved = await resolveSecretUrls(
      env,
      secretReader(
        { [databaseSecret]: JSON.stringify({ url: databaseUrl }), [redisSecret]: JSON.stringify({ url: redisUrl }) },
        requested,
      ),
    );

    assert.deepEqual(requested, [databaseSecret, redisSecret]);
    assert.deepEqual(resolved, { ...env, DATABASE_URL: databaseUrl, REDIS_URL: redisUrl });
    assert.equal("DATABASE_URL" in env, false);
  });

  test("keeps explicit urls without calling Secrets Manager", async () => {
    const env = { DATABASE_URL: databaseUrl, DATABASE_SECRET_ARN: databaseSecret, REDIS_URL: redisUrl };

    assert.deepEqual(await resolveSecretUrls(env, unused), env);
  });

  test("leaves the environment alone when no secret is configured", async () => {
    const env = { DATABASE_SECRET_ARN: "", LOG_LEVEL: "info" };

    assert.deepEqual(await resolveSecretUrls(env, unused), env);
  });

  for (const [label, secretArn, secretString] of [
    ["a binary secret", databaseSecret, undefined],
    ["plain text", databaseSecret, "s3cret-not-json"],
    ["JSON without a url", databaseSecret, JSON.stringify({ password: "s3cret" })],
    ["a url that is not postgres", databaseSecret, JSON.stringify({ url: "mysql://root:s3cret@db.internal/x" })],
    ["a url that is not redis", redisSecret, JSON.stringify({ url: databaseUrl })],
  ] as const) {
    test(`rejects ${label} without repeating the secret`, async () => {
      const variable = secretArn === databaseSecret ? "DATABASE_SECRET_ARN" : "REDIS_SECRET_ARN";
      const error = await resolveSecretUrls(
        { [variable]: secretArn },
        secretReader({ [secretArn]: secretString }),
      ).then(
        () => assert.fail("expected a ConfigError"),
        (reason: unknown) => reason,
      );

      assert.ok(error instanceof ConfigError);
      assert.match(error.message, new RegExp(variable));
      assert.doesNotMatch(error.message, /s3cret/);
    });
  }
});
