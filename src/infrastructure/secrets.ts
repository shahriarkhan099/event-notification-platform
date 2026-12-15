import { GetSecretValueCommand, type GetSecretValueCommandOutput } from "@aws-sdk/client-secrets-manager";
import { z } from "zod";
import { ConfigError } from "./config.js";

export type SecretReader = { send(command: GetSecretValueCommand): Promise<GetSecretValueCommandOutput> };

/** Each variable can be filled from a JSON secret holding a connection string of the expected scheme under "url". */
const SECRET_URLS = [
  { variable: "DATABASE_URL", secretArn: "DATABASE_SECRET_ARN", protocol: /^postgres(ql)?$/, scheme: "postgres" },
  { variable: "REDIS_URL", secretArn: "REDIS_SECRET_ARN", protocol: /^rediss?$/, scheme: "redis" },
] as const;

/**
 * Fills DATABASE_URL and REDIS_URL from the secrets named by DATABASE_SECRET_ARN and REDIS_SECRET_ARN. The function
 * configuration then holds only ARNs, and a rotated secret reaches every new execution environment without a redeploy.
 */
export async function resolveSecretUrls(env: NodeJS.ProcessEnv, secrets: SecretReader): Promise<NodeJS.ProcessEnv> {
  const resolved = { ...env };
  for (const { variable, secretArn, protocol, scheme } of SECRET_URLS) {
    const secretId = env[secretArn];
    if (env[variable] || !secretId) continue;

    const { SecretString } = await secrets.send(new GetSecretValueCommand({ SecretId: secretId }));
    const url = readUrl(SecretString, protocol);
    if (!url)
      throw new ConfigError(`${secretArn} must name a JSON secret with a ${scheme} connection string under "url"`);
    resolved[variable] = url;
  }
  return resolved;
}

// JSON.parse quotes the input in its error message, so the secret must never reach an error or a log.
function readUrl(secretString: string | undefined, protocol: RegExp): string | undefined {
  try {
    const secret = z.object({ url: z.url({ protocol }) }).safeParse(JSON.parse(secretString ?? ""));
    return secret.success ? secret.data.url : undefined;
  } catch {
    return undefined;
  }
}
