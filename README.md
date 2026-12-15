# Event notification platform

Customers subscribe over HTTP to the events of their own orders, by email or SMS, and prove they hold the address with a one-time code. When an order is placed, confirmed or rejected, each of the customer's verified subscriptions to that event is notified once, in the order the events happened, even when an event is delivered twice or workers race. The crash windows that can repeat a notification are listed under [Guarantees](#guarantees-and-how-they-hold), together with the key a channel sender uses to drop the repeat.

Order events come from [serverless-order-pipeline](https://github.com/shahriarkhan099/serverless-order-pipeline), and the only coupling between the two services is the event contract.

## Architecture

```mermaid
flowchart LR
  Client -->|bearer token| WAF[Web ACL] --> ALB[Load balancer]
  ALB --> API[HTTP API]
  API -->|one transaction| DB[(Postgres subscriptions + outbox)]
  API -->|verification code| SNS
  DB --> Relay[Outbox relay]
  Relay --> SubTopic[[Kafka notification.subscriptions]]

  Orders[[Kafka orders.events]] --> Pipe[EventBridge Pipe: order events only]
  Pipe -->|group = order id| Queue[[SQS FIFO delivery queue]]
  Queue --> Lambda[Lambda worker]
  Orders -.->|outside AWS| Consumer[Order consumer]
  Lambda --> Core{{deliver order}}
  Consumer --> Core
  Core -->|fenced lease per recipient| Ledger[(Postgres deliveries)]
  Core -.->|optional| Redis[(Redis rate limit)]
  Core --> SNS[[SNS fanout]]
  SNS -->|filter channel = email| Email[Email sender]
  SNS -->|filter channel = sms| Sms[SMS sender]
  Queue -->|after 5 receives| DLQ[[FIFO dead-letter queue]]
```

Five processes share one codebase:

| Process        | Entry point                 | On AWS                                                    |
| -------------- | --------------------------- | --------------------------------------------------------- |
| HTTP API       | `src/bin/api.ts`            | Fargate service behind an HTTPS load balancer, autoscaled |
| Outbox relay   | `src/bin/outbox-relay.ts`   | Fargate service, one task                                 |
| SQS worker     | `src/bootstrap/lambda.ts`   | Lambda                                                    |
| Prune          | `src/bin/prune.ts`          | Fargate task, daily at 03:30 UTC                          |
| Order consumer | `src/bin/order-consumer.ts` | not used; it replaces the pipe and Lambda elsewhere       |

## Contracts

The API and the events are specified in [`contracts/`](contracts), and tests hold the code to them:

- [`openapi.yaml`](contracts/openapi.yaml), OpenAPI 3.1. Every route the app serves is documented, and every documented status is produced by the real app and matches its schema and headers, `X-Request-Id` included.
- [`asyncapi.yaml`](contracts/asyncapi.yaml), AsyncAPI 3.0. Every event the relay sends matches its schema, the relay sends every documented event, and the delivery parser accepts every documented order event.

Both directions use CloudEvents 1.0 in structured JSON mode, with the Kafka header `content-type: application/cloudevents+json`. Of the events on `orders.events`, `order.placed`, `order.confirmed` and `order.rejected` are delivered and anything else is ignored:

```json
{
  "specversion": "1.0",
  "id": "0193c6a3-04c1-7a2e-8f6d-91b5e3c7a204",
  "source": "/order-pipeline",
  "type": "order.rejected",
  "subject": "0193c6a2-f7d0-7e35-a4b8-5c0e2d9f6a18",
  "time": "2026-12-15T09:31:12.008Z",
  "datacontenttype": "application/json",
  "data": {
    "orderId": "0193c6a2-f7d0-7e35-a4b8-5c0e2d9f6a18",
    "customerId": "customer-2",
    "sku": "lamp",
    "qty": 40,
    "reason": "out_of_stock"
  },
  "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
}
```

The relay publishes `subscription.created`, `subscription.verified` and `subscription.deleted` to `notification.subscriptions`, keyed by subscription id. Their `time` is when the outbox row was written, inside the transaction that made the change. The contact address is personal data and stays out of events.

## Guarantees and how they hold

**A subscription change and its event commit together.** Creating, verifying or deleting a subscription writes its outbox row in the same transaction. The relay reads rows in the order of a database sequence (`position`), locks them with `FOR UPDATE SKIP LOCKED` and marks them published in that transaction. Publishing is at least once: a crash after the broker ack and before the commit republishes the same event id.

**One bad outbox row does not stop the relay.** When the broker rejects a batch as unpublishable (too large, invalid), the relay sends the rows one at a time, parks each row the broker refuses with its error, and publishes the rest. Later rows of a parked subscription wait behind it, so that subscription's events never go out of order; other subscriptions carry on. Any other failure, such as a broker outage, rolls the batch back and retries with exponential backoff from `OUTBOX_POLL_INTERVAL_MS` up to `OUTBOX_MAX_BACKOFF_MS`.

**Only verified addresses are notified.** A new subscription is `pending`, and a six digit code goes to its address. Codes are stored as an HMAC keyed by `VERIFICATION_SECRET` and bound to the subscription id, expire after 15 minutes, allow 5 guesses counted in the same statement that reads the code, and are reissued at most once a minute. An address the user has already verified activates new topics straight away. A user can hold at most `SUBSCRIPTION_LIMIT` subscriptions; the count and the insert run under a per-user advisory lock, so concurrent requests cannot exceed it.

**Only the ordering customer is notified.** Recipients are the active subscriptions whose `user_id` is the event's `customerId` and whose `topic` is the event type. The user id is the subject of the caller's access token, never a request field.

**Each recipient is notified once per event.** Delivery claims `(event source, event id, subscription)` in Postgres with one `INSERT … ON CONFLICT DO UPDATE` that succeeds only for a new row or an expired lease, and increments `attempts`. The attempt number is the fencing token: every later update requires the row to still be `pending` with that attempt, so a worker whose lease expired cannot overwrite the worker that took over. It logs `delivery lease lost` and counts `lease_lost` instead. Each send has a deadline (`DELIVERY_SEND_TIMEOUT_MS`) that config requires to be shorter than the lease.

**Each order's events are notified in order.** The pipe puts events on a FIFO queue grouped by order id. When an event fails, the handler also reports every later event of the same order in that batch, and SQS delivers nothing more from the group until the failed one succeeds or reaches the dead-letter queue. The order consumer gets the same from Kafka, where order events are keyed by order id.

**One bad channel does not block the rest.** Every recipient is attempted. Settled deliveries stay settled, and the event is retried only if some are unfinished. After `DELIVERY_MAX_ATTEMPTS` a delivery is marked `failed`, logged at warn as `notification abandoned`, and counted as `abandoned`, which raises an alarm.

What is not guaranteed: if a worker dies, or its lease expires, after SNS accepted a message but before the row is marked `sent`, the next worker publishes that notification again. Every notification carries `deduplicationId`, the SHA-256 of the JSON array `[eventSource, eventId, subscriptionId]`, which is the same for every repeat and unambiguous whatever characters the parts contain. Channel senders drop repeats on it.

## Failure modes

| Failure                       | What happens                                                                                      | Signal                                              |
| ----------------------------- | ------------------------------------------------------------------------------------------------- | --------------------------------------------------- |
| SNS or a channel slow or down | Sends time out, leases are released, the event is retried; after the attempts, deliveries fail    | `abandoned` alarm, queue age alarm                  |
| Worker dies mid-delivery      | Its leases expire after `DELIVERY_LEASE_SECONDS` and the redelivered event reclaims them          | at most one repeat, dropped by `deduplicationId`    |
| Send outlives its lease       | The late worker's update is refused                                                               | `lease_lost` alarm                                  |
| Malformed order event         | Fails five receives, then moves to the dead-letter queue; its order's later events wait meanwhile | dead-letter alarm                                   |
| Redis down                    | The rate limit check fails within a second and the event is retried; nothing is sent unlimited    | `retrying` count, queue age alarm                   |
| Postgres down                 | Requests get `500`, deliveries are retried, the relay backs off                                   | API 5xx, queue age and outbox age alarms            |
| Broker down                   | The relay backs off and events wait in the outbox                                                 | outbox age alarm                                    |
| Broker refuses an outbox row  | The row is parked; that subscription's later events wait                                          | parked alarm                                        |
| Relay or its collector stops  | Events wait in the outbox                                                                         | outbox age alarm, which treats silence as breaching |
| Prune or migration task fails | The task stops with a non-zero exit or never starts                                               | alarm topic, through an EventBridge rule            |
| Abusive client                | The web ACL blocks an IP over `ApiRequestsPerIp` per five minutes                                 | WAF metrics                                         |

## Design decisions

- **SNS is the boundary to channel senders.** This service decides who is notified and records that it happened. It publishes one message per recipient to an SNS topic with `channel` and `messageType` (`notification` or `verification`) attributes, and each channel sender subscribes with a filter policy. A new channel is a new subscriber, with no change here. The senders are deliberately outside this repository.
- **Two ingestion paths, one delivery core.** On AWS, an EventBridge Pipe reads `orders.events`, drops everything but the three order events, and puts the CloudEvent itself on a FIFO queue with the order id as the group. Lambda gets per-message retries, a dead-letter queue, partial batch failures and a concurrency cap. Outside AWS the order consumer reads the topic directly. Both call the same `deliver order` use case. Run one per environment; running both is safe, because the ledger turns the second into `skipped`, but wasteful.
- **Postgres is the only delivery lock.** The fenced row is the record either way, so a second lock in Redis would add a failure mode without adding safety. Redis is used where it fits: a fixed-window rate limit shared by all workers.
- **Ports and adapters.** `domain` and `application` have no I/O and define the ports, including the token verifier and logger the HTTP layer uses. Prisma, Kafka, Redis, SNS and OpenTelemetry are adapters in `infrastructure`; Express, the Kafka consumer and the SQS handler are driving adapters in `interfaces`; `bootstrap` and `bin` wire them. The delivery core is tested against in-memory fakes, and each adapter against the real service.
- **Prisma 7 without a native engine.** The client uses the `pg` driver adapter and is generated into `src`, so the bundles are plain JavaScript and WASM with no platform binaries. Each connection sets `statement_timeout` and `idle_in_transaction_session_timeout`.
- **Kafka through librdkafka.** Confluent maintains `@confluentinc/kafka-javascript`, while KafkaJS is no longer maintained. Its native binding is the one dependency that is not bundled.
- **Old records are pruned.** Published outbox rows are deleted after `OUTBOX_RETENTION_DAYS` and delivery records after `DELIVERY_RETENTION_DAYS`, in batches. A delivery record is what makes a redelivered event a no-op, so its retention must outlast any replay of the order topic or the queue.
- **Configuration fails fast.** Each process validates only the variables it needs, at startup. In production the API and delivery refuse to start without `SNS_TOPIC_ARN`, and every process refuses Postgres without TLS.
- **The load balancer checks liveness.** If it checked readiness, a database outage would take every task out of service at once, and the load balancer would then fail open to all of them anyway. `/health/ready` stays for operators and dashboards.

## Security

- Tokens: expiring RS256 or ES256 bearer tokens from one issuer for this API's audience, checked against the issuer's published keys, fetched over HTTPS in production. Another user's subscription is reported as missing, so ids cannot be probed.
- Addresses are verified before anything is sent to them beyond the code itself, and the per-user limit bounds how many codes one account can trigger.
- The load balancer sits behind a WAF web ACL with a per-IP rate rule and the AWS common rule set. The rule set's 8 KB body rule only counts, because the API rejects bodies over 16 KiB with its own `413`.
- Secrets live in Secrets Manager. Each task family has its own execution role that can read only its own secrets: the API the database and verification secrets, the relay the database and its Kafka credentials, migration and prune the database. The Lambda function resolves its database and Redis URLs from secret ARNs at startup.
- Postgres connections verify the server certificate in production (`DATABASE_TLS=verify-full`, the default and the only accepted value there). The Lambda runtime's RDS CA bundle is trusted through `NODE_EXTRA_CA_CERTS`. The runtime image trusts Node's public CAs, which covers RDS Proxy; for a database signed by the RDS CA, build the bundle into the image and pass its path as `DatabaseCaFile`. The migration task connects through Prisma's schema engine, which takes TLS settings from the `sslmode` in the URL.
- Images are distroless and non-root. The service containers run on a read-only root filesystem. The collector sidecars do not, because the collector image is not built for one.

## Telemetry

Container processes export traces and metrics over OTLP/HTTP when `OTEL_EXPORTER_OTLP_ENDPOINT` is set. On ECS that is an AWS Distro for OpenTelemetry collector in the same task, pinned by digest, which forwards traces to X-Ray and the declared metrics to CloudWatch in the `NotificationPlatform` namespace with `service.name` as a dimension.

**One trace follows an order across both services.** The API continues the caller's `traceparent`. An outbox row stores the trace context of the transaction that wrote it, and the relay sends it with the event as the CloudEvents distributed tracing extension, in a producer span linked to every event in the batch. Processing an order event continues that event's trace. Log lines carry `trace_id` and `span_id`. The Lambda worker's spans are recorded when the `AdotLambdaLayerArn` parameter adds the ADOT layer, which the template enables with `AWS_LAMBDA_EXEC_WRAPPER=/opt/otel-handler` and active X-Ray tracing; without it they are no-ops.

The Lambda worker writes its metrics as CloudWatch Embedded Metric Format to stdout, with `service` as a dimension. Both implement one `Metrics` port.

| Metric                          | Type           | Attributes                                                                        |
| ------------------------------- | -------------- | --------------------------------------------------------------------------------- |
| `http.server.request.duration`  | histogram, `s` | `http.request.method`, `http.route`, `http.response.status_code` or `error.type`  |
| `notification.deliveries`       | counter        | `outcome`: `sent`, `skipped`, `suppressed`, `abandoned`, `retrying`, `lease_lost` |
| `outbox.oldest_unpublished.age` | gauge, `s`     |                                                                                   |
| `outbox.parked`                 | gauge          |                                                                                   |
| `outbox.events.published`       | counter        |                                                                                   |
| `outbox.events.parked`          | counter        |                                                                                   |
| `outbox.batches.failed`         | counter        |                                                                                   |

Routes are labelled by pattern, never by raw path. A request the client abandons is recorded once, with `error.type` `aborted`.

## Alarms

Every alarm notifies the KMS-encrypted alarm topic when it fires and when it clears, and treats missing data explicitly. Set `AlarmEmail` to subscribe an address.

| Alarm                          | Fires when                                                                |
| ------------------------------ | ------------------------------------------------------------------------- |
| `delivery-dlq-not-empty`       | an order event is in the dead-letter queue                                |
| `delivery-queue-behind`        | the oldest queued order event is over ten minutes old                     |
| `delivery-function-errors`     | the function crashed or timed out                                         |
| `deliveries-abandoned`         | a notification used all its attempts                                      |
| `delivery-leases-lost`         | a send finished after its lease was taken over                            |
| `api-5xx`                      | the API answered with server errors in three of five minutes              |
| `outbox-behind`                | the oldest unpublished event is over five minutes old, or the gauge stops |
| `outbox-parked`                | an outbox row is parked                                                   |
| failed task rule (EventBridge) | a prune or migration task stops with a non-zero exit or fails to start    |

## Layout

```
contracts/           OpenAPI and AsyncAPI documents
src/
  domain/            subscription rules, order event contract
  application/       ports, delivery core, outbox relay loop, subscriptions and verification, pruning
  infrastructure/    config, secrets, auth, logging, lifecycle, prisma/, kafka/, redis/, notifiers/, telemetry/
  interfaces/        http/ (Express 5), kafka/ (order consumer), lambda/ (SQS handler)
  bootstrap/         delivery wiring shared by the consumer and Lambda, and the Lambda entry point
  bin/               process entry points
  shared/            CloudEvents envelope, tracing, async helpers
test/
  unit/              no I/O
  integration/       real Postgres, Redis and Kafka, and the entry points as processes
  support/           fakes, fixtures, contract checks, a fake SNS endpoint, helpers
scripts/bundle.ts    bundles the entry points for the image
prisma/              schema and migrations
infra/template.yaml  Fargate services, load balancer, web ACL, pipe, queues, Lambda, SNS, schedule, alarms (SAM)
.github/workflows/   ci.yml on every push, deploy.yml on demand
```

## API

Every request outside the health checks needs a bearer token. The complete contract is [`contracts/openapi.yaml`](contracts/openapi.yaml).

| Method | Path                                   | Result                                                                                   |
| ------ | -------------------------------------- | ---------------------------------------------------------------------------------------- |
| POST   | `/subscriptions`                       | `201` created, `200` already subscribed, `409` over the per-user limit                   |
| POST   | `/subscriptions/{id}/verification`     | `200` active, `422` wrong code, `410` no code waiting, `404` when it is not the caller's |
| GET    | `/subscriptions?topic=&limit=&cursor=` | the caller's subscriptions, at most 100 per page                                         |
| DELETE | `/subscriptions/{id}`                  | `204`, or `404` when it is not the caller's                                              |
| GET    | `/health/live`                         | process is up                                                                            |
| GET    | `/health/ready`                        | database reachable, otherwise `503`                                                      |

```bash
TOKEN=$(curl -s localhost:8091/default/token -d grant_type=client_credentials -d client_id=customer-1 \
  -d client_secret=demo -d scope=notification-api | jq -r .access_token)

curl -s -X POST localhost:3002/subscriptions -H "authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' -d '{"channel":"email","address":"ada@example.com","topic":"order.confirmed"}'

# Locally the code is in the API's log line "verification code sent".
curl -s -X POST localhost:3002/subscriptions/<id>/verification -H "authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' -d '{"code":"<code>"}'
```

`channel` is `email` (a valid address, stored lowercase) or `sms` (an E.164 number), and `topic` is one of the three order events. Subscribing again to a pending subscription sends a new code. An error is a problem document:

```json
{
  "type": "about:blank",
  "title": "Bad Request",
  "status": 400,
  "detail": "One or more fields are invalid.",
  "errors": [{ "detail": "must be an E.164 phone number", "pointer": "#/address" }]
}
```

Responses outside the health checks carry `X-Request-Id`: the caller's own when it is safe to log, otherwise a new UUID.

## Running locally

Requires Node 24 and Docker.

```bash
cp .env.example .env
docker compose up -d          # Postgres 17, Redis 8, Kafka 4 with topics, an identity provider
npm ci
npm run db:generate
npm run db:migrate

npm run dev                   # API on :3002
npm run start:outbox-relay
npm run start:order-consumer
npm run db:prune              # what the daily task runs
```

The services use shifted host ports (Postgres `54330`, Redis `63790`, Kafka `9094`, identity provider `8091`), so the stack runs next to a local Postgres or Redis and next to the order pipeline's stack. The identity provider issues a token for any client id, and that id becomes the user id. Without `SNS_TOPIC_ARN`, codes and notifications are written to the log instead of SNS.

To run the whole flow, start [serverless-order-pipeline](https://github.com/shahriarkhan099/serverless-order-pipeline) as its README describes and point the order consumer at its broker:

```bash
KAFKA_BROKERS=127.0.0.1:9092 npm run start:order-consumer
```

Subscribe and verify `customer-1` as shown under [API](#api), then place an order as `customer-1` in the order pipeline. The consumer logs a notification when the order is placed and another when it is confirmed or rejected. A new consumer group starts at the newest event, so start the consumer before placing the order.

## Configuration

| Variable                                     | Used by               | Default                                                                |
| -------------------------------------------- | --------------------- | ---------------------------------------------------------------------- |
| `DATABASE_URL`                               | all                   | required                                                               |
| `DATABASE_SECRET_ARN`                        | Lambda                | fills an unset `DATABASE_URL` from the secret's `url`                  |
| `DATABASE_POOL_MAX`                          | all                   | `10`                                                                   |
| `DATABASE_TLS`                               | all                   | `verify-full` in production, the only value it accepts; else `disable` |
| `DATABASE_CA_FILE`                           | all                   | unset, the trusted CAs; needs `verify-full`                            |
| `DATABASE_STATEMENT_TIMEOUT_MS`              | all                   | `10000`                                                                |
| `DATABASE_IDLE_IN_TRANSACTION_TIMEOUT_MS`    | all                   | `30000`                                                                |
| `NODE_ENV`, `LOG_LEVEL`                      | all                   | `development`, `info`                                                  |
| `PORT`                                       | API                   | `3002`                                                                 |
| `AUTH_ISSUER`, `AUTH_AUDIENCE`               | API                   | required                                                               |
| `AUTH_JWKS_URL`                              | API                   | required, HTTPS in production                                          |
| `VERIFICATION_SECRET`                        | API                   | required, at least 32 characters                                       |
| `SUBSCRIPTION_LIMIT`                         | API                   | `20` per user                                                          |
| `SNS_TOPIC_ARN`                              | API, consumer, Lambda | required in production; unset logs instead                             |
| `KAFKA_BROKERS`                              | relay, consumer       | required, comma separated                                              |
| `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` | relay, consumer       | unset for plaintext; SASL/SCRAM over TLS when set                      |
| `KAFKA_CLIENT_ID`                            | relay, consumer       | `notification-platform`                                                |
| `KAFKA_GROUP_ID`                             | consumer              | `notification-delivery`                                                |
| `OUTBOX_BATCH_SIZE`                          | relay                 | `100`                                                                  |
| `OUTBOX_POLL_INTERVAL_MS`                    | relay                 | `1000`                                                                 |
| `OUTBOX_MAX_BACKOFF_MS`                      | relay                 | `30000`                                                                |
| `OTEL_EXPORTER_OTLP_ENDPOINT`                | API, relay, consumer  | unset, nothing exported                                                |
| `DELIVERY_LEASE_SECONDS`                     | consumer, Lambda      | `300`; the template sets `150`                                         |
| `DELIVERY_SEND_TIMEOUT_MS`                   | consumer, Lambda      | `10000`, must be shorter than the lease; the template sets `5000`      |
| `DELIVERY_MAX_ATTEMPTS`                      | consumer, Lambda      | `5`                                                                    |
| `DELIVERY_CONCURRENCY`                       | consumer, Lambda      | `8`                                                                    |
| `DELIVERY_PAGE_SIZE`                         | consumer, Lambda      | `500`                                                                  |
| `DELIVERY_RATE_LIMIT`                        | consumer, Lambda      | off; needs `REDIS_URL`                                                 |
| `DELIVERY_RATE_WINDOW_SECONDS`               | consumer, Lambda      | `3600`                                                                 |
| `REDIS_URL`                                  | consumer, Lambda      | only with a rate limit                                                 |
| `REDIS_SECRET_ARN`                           | Lambda                | fills an unset `REDIS_URL` from the secret's `url`                     |
| `OUTBOX_RETENTION_DAYS`                      | prune                 | `7`                                                                    |
| `DELIVERY_RETENTION_DAYS`                    | prune                 | `30`                                                                   |
| `PRUNE_BATCH_SIZE`                           | prune                 | `1000`                                                                 |

On AWS the timings line up as Lambda timeout (30 s) < `DELIVERY_LEASE_SECONDS` (150) ≤ the queue's visibility timeout (180), so a redelivered event finds the earlier leases expired instead of spending a receive on them.

## Testing

```bash
npm run lint
npm run lint:contracts  # both contracts, against Redocly's recommended rules
npm run format:check
npm run typecheck
npm test                # unit + integration, 100% line, branch and function coverage
npm run test:unit       # no services needed
```

Integration tests use the services from `docker compose` and the variables in `.env`. Among other things they cover:

- concurrent claims, lease expiry, and a late worker fenced out by a one-second lease in real Postgres
- the database constraints, sequence order and session timeouts
- the per-user limit under concurrent requests, and the whole verification flow over HTTP
- the relay's order, parking of a message the real broker refuses as too large, and the hold on the rest of that subscription
- a Kafka redelivery after a failed delivery, and one trace from an outbox write through Kafka to the order consumer
- the Lambda entry point invoked the way the runtime calls it, publishing to a local SNS endpoint with the Redis rate limit, and a send that outlives its deadline
- every entry point started as a process, probed, and stopped with SIGTERM
- an OTLP export received by a local collector, and both contracts

They truncate tables, so they refuse a database whose name does not end in `_test`, and test files run one at a time. Run one file with `node --env-file=.env --import tsx --test test/integration/delivery-ledger.test.ts`.

CI runs the same checks against Postgres, Redis and Kafka service containers, after `npm audit signatures`. It builds both images natively on ARM64, loads the Kafka binding, boots the API read-only in the runtime image and scans it with Trivy, failing on fixable critical or high findings. It lints the template with cfn-lint and `sam validate --lint`, and runs `sam build`. Actions are pinned to commit SHAs, and Dependabot proposes updates weekly, once a release is a week old.

## Deploying

`infra/template.yaml` is one SAM stack with both halves: the delivery path (pipe, FIFO queues, Lambda, SNS topic) and the containers on ECS Fargate, plus the web ACL, alarms and alarm topic. Every task runs on ARM64 and gets its secrets from Secrets Manager, never from the template.

### Release

Run the `deploy` workflow from the Actions tab. It uses the `production` environment, and a second run waits for the first instead of cancelling it. It:

1. builds both images natively on ARM64 and pushes them to ECR, tagged with the commit SHA, and deploys them by digest
2. registers a revision of the stack's migration task definition with the new migration image, runs it in the private subnets, and fails unless it exits 0
3. runs `sam build` and `sam package`, then `aws cloudformation deploy` with the new `ImageUri` and `MigrationImageUri`; every other parameter keeps its current value
4. waits for the API and relay services to become stable and checks `ApiUrl/health/live`

It needs these repository variables:

| Variable                  | Value                                                                              |
| ------------------------- | ---------------------------------------------------------------------------------- |
| `AWS_REGION`              | the stack's region                                                                 |
| `AWS_DEPLOY_ROLE_ARN`     | the role the workflow assumes through GitHub's OIDC provider                       |
| `ECR_REPOSITORY`          | the ECR repository name                                                            |
| `STACK_NAME`              | the stack                                                                          |
| `ARTIFACT_BUCKET`         | an S3 bucket for packaged code                                                     |
| `CLOUDFORMATION_ROLE_ARN` | optional; a service role CloudFormation uses, so the deploy role needs less itself |

The deploy role trusts `token.actions.githubusercontent.com` for this repository's `production` environment only. It needs to push to the ECR repository, read and write the artifact bucket, describe the stack and deploy change sets, register task definitions and run, describe and wait on tasks and services in the cluster, and pass the migration execution role. Without `CLOUDFORMATION_ROLE_ARN`, it also needs every permission the stack's resources need to be created.

The manual equivalent, from a machine with Docker, the AWS CLI and SAM CLI:

```bash
docker build --platform linux/arm64 --target runtime -t <repository>:<sha> . && docker push <repository>:<sha>
docker build --platform linux/arm64 --target migrate -t <repository>:<sha>-migrate . && docker push <repository>:<sha>-migrate
# register the migration task definition with the new image, then:
aws ecs run-task --cluster <ClusterName> --task-definition <revision> --launch-type FARGATE \
  --network-configuration 'awsvpcConfiguration={subnets=[<PrivateSubnetIds>],securityGroups=[<TaskSecurityGroupIds>]}'
npm ci && npm run db:generate
PATH="$PWD/node_modules/.bin:$PATH" sam build --template infra/template.yaml
sam deploy --parameter-overrides ImageUri=<repository>@<digest> MigrationImageUri=<repository>@<digest>
```

### Migrations

Migrations are forward-only and run before the services move to the new release, so the old release must keep working against the new schema. A change that removes or renames something is split: the first release adds the new shape and writes both, and a later release drops the old one once nothing reads it. An index on a large table is built with `CREATE INDEX CONCURRENTLY IF NOT EXISTS`, alone in its migration, so writes continue during the build. An interrupted build leaves an invalid index, which has to be dropped before the migration runs again.

### First deployment

`npm ci`, `npm run db:generate`, `sam build --template infra/template.yaml` with `node_modules/.bin` on `PATH`, so SAM bundles with the locked esbuild, and `sam deploy --guided`. It asks for the VPC and its subnets, an ACM certificate and the domain it covers, the token issuer, audience and key set URL, the brokers, and the Secrets Manager secrets: the database URL under `url`, SASL/SCRAM credentials for the pipe and the relay, the verification secret under `secret`, and optionally the Redis URL under `url`. Point the domain at the `LoadBalancerDnsName` output with an alias record. Then run the migration task once before traffic arrives.

The private subnets must reach Postgres and the brokers, and AWS APIs through a NAT gateway or interface endpoints (ECR, CloudWatch Logs, X-Ray, SNS, Secrets Manager, STS and EventBridge Pipes data). A new pipe starts at the newest record, so a first deployment does not notify customers about old orders. Lambda concurrency is capped with `MaxConcurrency` to bound database connections.

Elsewhere, the runtime image starts the API, and every other process is the same image with its bundle as the command, such as `docker run <image> dist/bin/outbox-relay.mjs`.

## Runbook

**Dead-letter queue not empty.** Read the messages without deleting them (`aws sqs receive-message --queue-url <DeadLetterQueueUrl> --visibility-timeout 0 --attribute-names All`) and find the reason in the function's log by the event id: `malformed order event` for a payload that does not match the contract, `order event delivery incomplete` for deliveries that kept failing. Fix the cause, then move them back with `aws sqs start-message-move-task --source-arn <dead-letter queue ARN> --destination-arn <delivery queue ARN>`. Recipients already notified are skipped. A message that can never be delivered is deleted from the dead-letter queue instead.

**Outbox row parked.** List them with `SELECT id, aggregate_id, type, parked_at, last_error FROM outbox WHERE parked_at IS NOT NULL ORDER BY position;`. The relay also logs each one at error level. Fix the cause, such as the topic's `max.message.bytes`, then requeue with `UPDATE outbox SET parked_at = NULL, last_error = NULL WHERE id = '<id>';`. The row and every row of that subscription behind it are published in order on the next poll. To give up on a row instead, `UPDATE outbox SET parked_at = NULL, published_at = now() WHERE id = '<id>';`, which releases the rows behind it.

**Deliveries abandoned.** `SELECT * FROM deliveries WHERE status = 'failed' ORDER BY updated_at DESC;` shows each one with its `last_error`, and the log line `notification abandoned` has the same. Once the channel works again, resend one event by deleting its failed rows and sending the event to the queue again: `aws sqs send-message --queue-url <DeliveryQueueUrl> --message-group-id <orderId> --message-body file://event.json`. Settled recipients are skipped.

**Leases lost.** A worker spent longer on a delivery than `DELIVERY_LEASE_SECONDS` allows, so another took it over and the notification may have gone out twice, with the same `deduplicationId`. Look for slow sends or database calls around the `delivery lease lost` log lines. If sends are legitimately slow, raise the lease together with the queue's visibility timeout, keeping the send deadline shorter than the lease.

**Prune or migration task failed.** The alarm message names the task. Its log is in `/ecs/<stack>` under the `prune` or `migrate` prefix. A failed prune is retried the next night and is safe to run by hand with `aws ecs run-task`. A failed migration stops the deploy before any service changes; fix it and run the workflow again.

## License

[MIT](LICENSE)
