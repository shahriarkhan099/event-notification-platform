import { createServer } from "node:http";
import type { AddressInfo } from "node:net";

export type FakeSns = {
  url: string;
  /** Form fields of every Publish request, such as TopicArn and Message. */
  published: Record<string, string>[];
  /** While set, requests are accepted but never answered. */
  hang: boolean;
  close: () => Promise<void>;
};

const PUBLISHED = `<PublishResponse xmlns="http://sns.amazonaws.com/doc/2010-03-31/">
  <PublishResult><MessageId>message-1</MessageId></PublishResult>
  <ResponseMetadata><RequestId>request-1</RequestId></ResponseMetadata>
</PublishResponse>`;

/** Answers the SNS query API locally. Point the SDK at it with AWS_ENDPOINT_URL_SNS. */
export async function startFakeSns(): Promise<FakeSns> {
  const fake: Omit<FakeSns, "url" | "close"> = { published: [], hang: false };
  const server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk: Buffer) => chunks.push(chunk));
    req.on("end", () => {
      if (fake.hang) return;
      fake.published.push(Object.fromEntries(new URLSearchParams(Buffer.concat(chunks).toString())));
      res.writeHead(200, { "content-type": "text/xml" }).end(PUBLISHED);
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  return Object.assign(fake, {
    url: `http://127.0.0.1:${port}`,
    close: () =>
      new Promise<void>((resolve) => {
        server.closeAllConnections();
        server.close(() => resolve());
      }),
  });
}
