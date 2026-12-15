import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { DataPointType, MetricReader, type MetricData } from "@opentelemetry/sdk-metrics";
import { EmfMetrics } from "../../../src/infrastructure/telemetry/emf-metrics.js";
import { createTelemetry } from "../../../src/infrastructure/telemetry/otel.js";

class CollectingReader extends MetricReader {
  protected override onForceFlush(): Promise<void> {
    return Promise.resolve();
  }

  protected override onShutdown(): Promise<void> {
    return Promise.resolve();
  }

  async metrics(): Promise<MetricData[]> {
    const { resourceMetrics } = await this.collect();
    return resourceMetrics.scopeMetrics.flatMap((scope) => scope.metrics);
  }
}

describe("OpenTelemetry metrics", () => {
  test("records counters and second-based histograms under the service resource", async () => {
    const reader = new CollectingReader();
    const telemetry = createTelemetry("notification-api", { otlpEndpoint: undefined }, [reader]);

    telemetry.metrics.count("outbox.events.published", 3);
    telemetry.metrics.count("outbox.events.published", 2);
    telemetry.metrics.duration("http.server.request.duration", 0.02, { "http.route": "/orders" });
    telemetry.metrics.duration("http.server.request.duration", 0.3, { "http.route": "/orders" });
    telemetry.metrics.gauge("outbox.parked", 4);
    telemetry.metrics.gauge("outbox.parked", 2);

    const { resourceMetrics } = await reader.collect();
    assert.equal(resourceMetrics.resource.attributes["service.name"], "notification-api");

    const [counter, histogram, gauge] = await reader.metrics();
    assert.equal(counter?.dataPointType, DataPointType.SUM);
    assert.equal(counter.dataPoints[0]?.value, 5);
    assert.equal(histogram?.dataPointType, DataPointType.HISTOGRAM);
    assert.equal(histogram.descriptor.unit, "s");
    const [point = assert.fail("no histogram point")] = histogram.dataPoints;
    assert.deepEqual(point.attributes, { "http.route": "/orders" });
    assert.equal(point.value.count, 2);
    assert.ok(point.value.buckets.boundaries.includes(0.025));
    assert.equal(gauge?.dataPointType, DataPointType.GAUGE);
    assert.equal(gauge.dataPoints[0]?.value, 2);

    await telemetry.shutdown();
  });
});

describe("EmfMetrics", () => {
  test("writes one embedded metric document per measurement with attributes as dimensions", (t) => {
    const written: string[] = [];
    const write = t.mock.method(process.stdout, "write", (chunk: string | Uint8Array) => {
      written.push(chunk.toString());
      return true;
    });
    const metrics = new EmfMetrics({ namespace: "NotificationPlatform", serviceName: "notification-delivery" });

    metrics.count("notification.deliveries", 1, { outcome: "sent" });
    metrics.duration("delivery.duration", 0.05);
    metrics.gauge("delivery.backlog", 3);
    write.mock.restore();

    const [count, duration, gauge] = written.map(
      (line) => JSON.parse(line) as Record<string, unknown> & { _aws: { CloudWatchMetrics: unknown[] } },
    );
    assert.equal(count?.["notification.deliveries"], 1);
    assert.equal(count.outcome, "sent");
    assert.deepEqual(count._aws.CloudWatchMetrics, [
      {
        Namespace: "NotificationPlatform",
        Dimensions: [["service", "outcome"]],
        Metrics: [{ Name: "notification.deliveries", Unit: "Count" }],
      },
    ]);
    assert.deepEqual(duration?._aws.CloudWatchMetrics, [
      {
        Namespace: "NotificationPlatform",
        Dimensions: [["service"]],
        Metrics: [{ Name: "delivery.duration", Unit: "Seconds" }],
      },
    ]);
    assert.deepEqual(gauge?._aws.CloudWatchMetrics, [
      {
        Namespace: "NotificationPlatform",
        Dimensions: [["service"]],
        Metrics: [{ Name: "delivery.backlog", Unit: "None" }],
      },
    ]);
  });
});
