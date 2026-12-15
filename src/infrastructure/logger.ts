import { isSpanContextValid, trace } from "@opentelemetry/api";
import { pino, type DestinationStream } from "pino";
import type { Logger } from "../application/ports.js";
import type { LogLevel } from "./config.js";

/** Writes JSON lines to stdout unless a destination is given. */
export function createLogger(options: { service: string; level: LogLevel }, destination?: DestinationStream): Logger {
  return pino(
    {
      level: options.level,
      base: { service: options.service },
      timestamp: pino.stdTimeFunctions.isoTime,
      formatters: { level: (label) => ({ level: label }) },
      // Lines logged inside a span carry its ids, so a log search leads straight to the trace.
      mixin: () => {
        const span = trace.getActiveSpan()?.spanContext();
        return span && isSpanContextValid(span) ? { trace_id: span.traceId, span_id: span.spanId } : {};
      },
      redact: {
        paths: ["address", "*.address", "req.headers.authorization", "req.headers.cookie"],
        censor: "[redacted]",
      },
    },
    destination,
  );
}
