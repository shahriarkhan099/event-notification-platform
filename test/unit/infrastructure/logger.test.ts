import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { context, INVALID_SPAN_CONTEXT, trace } from "@opentelemetry/api";
import { createLogger } from "../../../src/infrastructure/logger.js";
import { tracer } from "../../../src/shared/tracing.js";
import "../../support/tracing.js";

function capturingLogger() {
  const lines: Record<string, unknown>[] = [];
  const logger = createLogger(
    { service: "notification-api", level: "info" },
    { write: (line) => void lines.push(JSON.parse(line) as Record<string, unknown>) },
  );
  return { logger, lines };
}

describe("createLogger", () => {
  test("adds the active span's ids to each line, and nothing outside a valid span", () => {
    const { logger, lines } = capturingLogger();

    logger.info("outside");
    const ids = tracer.startActiveSpan("work", (span) => {
      logger.info("inside");
      span.end();
      return { trace_id: span.spanContext().traceId, span_id: span.spanContext().spanId };
    });
    context.with(trace.setSpanContext(context.active(), INVALID_SPAN_CONTEXT), () => logger.info("invalid"));

    const [outside, inside, invalid] = lines;
    assert.deepEqual([outside?.trace_id, invalid?.trace_id], [undefined, undefined]);
    assert.deepEqual({ trace_id: inside?.trace_id, span_id: inside?.span_id }, ids);
  });

  test("redacts contact addresses and credentials", () => {
    const { logger, lines } = capturingLogger();

    logger.info(
      {
        address: "ada@example.com",
        subscription: { address: "+8801712345678" },
        req: { headers: { authorization: "Bearer secret", cookie: "session=secret" } },
      },
      "subscribed",
    );

    const serialized = JSON.stringify(lines[0]);
    assert.equal(serialized.includes("ada@example.com"), false);
    assert.equal(serialized.includes("+8801712345678"), false);
    assert.equal(serialized.includes("secret"), false);
    assert.deepEqual([lines[0]?.service, lines[0]?.level], ["notification-api", "info"]);
  });
});
