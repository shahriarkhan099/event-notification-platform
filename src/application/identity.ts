/** Who is calling, as established by a verified access token. */
export type Caller = { id: string };

export type TokenVerifier = (token: string) => Promise<Caller>;

/** The token itself is at fault, so the caller gets a 401. Anything else, such as an unreachable key set, is ours. */
export class InvalidTokenError extends Error {
  override readonly name = "InvalidTokenError";
}
