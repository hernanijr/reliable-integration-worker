# reliable-integration-worker

[![CI](https://github.com/hernanijr/reliable-integration-worker/actions/workflows/ci.yml/badge.svg)](https://github.com/hernanijr/reliable-integration-worker/actions/workflows/ci.yml)

A small, tested reference for delivering business events to an unreliable external system: **idempotency, retries with exponential backoff and jitter, permanent-error detection, a dead letter queue with replay, and correlation IDs**. Built with Node.js 24, TypeScript, BullMQ, and Redis.

It is the companion code for the article [Reliable asynchronous integrations: idempotency, retries with backoff, and a DLQ](https://hernani.dev/en/writing/reliable-async-integrations/).

```mermaid
flowchart LR
    caller([Caller]) -- "POST /events" --> api[API]
    api -- "202 Accepted" --> caller
    api -- "jobId = event id" --> queue[(integration queue)]
    queue --> worker[Worker]
    worker -- "Idempotency-Key<br/>X-Correlation-Id" --> target[External system]
    worker -. "transient error:<br/>retry with backoff" .-> queue
    worker -- "permanent error or<br/>attempts exhausted" --> dlq[(dead letter queue)]
    dlq -- "pnpm dlq replay" --> queue
    worker <--> store[(delivered keys)]
```

## What each decision protects against

| Failure | Decision | Where |
| --- | --- | --- |
| The external system is slow or down, and the caller waits or fails with it | The API only records the event and answers `202`; a worker delivers it later | [`src/api.ts`](src/api.ts) |
| A publisher sends the same event twice | The business event ID is the job ID, so BullMQ keeps one job | [`src/queues.ts`](src/queues.ts) |
| The same event arrives again as a new job, or is replayed | A Redis record of delivered idempotency keys skips the call | [`src/idempotency-store.ts`](src/idempotency-store.ts) |
| The target applied the request but the answer was lost (timeout, crash) | Every attempt sends the same `Idempotency-Key`, so the target returns the original result instead of applying it twice | [`src/target-client.ts`](src/target-client.ts) |
| Timeouts, `429`, and `5xx` | Retried with exponential backoff and jitter, so many failing jobs do not retry in lockstep | [`src/queues.ts`](src/queues.ts) |
| A `4xx` such as an invalid payload, which fails the same way every time | `UnrecoverableError` stops retries on the first attempt | [`src/target-client.ts`](src/target-client.ts) |
| An event fails for good | It moves to a DLQ with the reason, attempt count, and original event; `pnpm dlq replay` sends it back once the cause is fixed | [`src/worker.ts`](src/worker.ts), [`src/dead-letter.ts`](src/dead-letter.ts) |
| "What happened to *this* contract?" | One `correlationId` travels from the request through the job, every log line, and the outgoing call | [`src/worker.ts`](src/worker.ts) |

### A detail that is easy to miss

The common DLQ check, `job.attemptsMade >= job.opts.attempts`, misses permanent errors: a job stopped by `UnrecoverableError` on its first attempt has `attemptsMade = 1` out of `5`. [`isFinalFailure`](src/worker.ts) also checks the error type, and [a test](test/delivery.test.ts) covers that case.

## Run it

Requirements: Node.js 24 (see [`.nvmrc`](.nvmrc)), pnpm, and Docker.

```sh
pnpm install
docker compose up -d        # Redis on localhost:6379
```

In three terminals:

```sh
pnpm fake-target            # a simulated external system on :4000
RETRY_BACKOFF_MS=500 pnpm worker
pnpm api                    # POST /events on :3000
```

Send an event. The `simulate` field picks how the fake target behaves: `ok`, `flaky` (two `503`s, then success), `slow-ack` (applies the request, then answers after the client gave up), `reject` (`400`), or `down` (`503` until it recovers).

```sh
curl -s localhost:3000/events \
  -H 'content-type: application/json' \
  -H 'x-correlation-id: demo-1' \
  -d '{"id":"evt-1","type":"contract.signed","contractId":"c-42","payload":{"simulate":"flaky"}}'
```

The worker logs every attempt with the same `correlationId`. To see the DLQ:

```sh
pnpm dlq list
kill -USR2 <fake-target pid>   # make a "down" target recover
pnpm dlq replay <job-id>
```

### Configuration

| Variable | Default | Used by |
| --- | --- | --- |
| `REDIS_URL` | `redis://127.0.0.1:6379` | all |
| `TARGET_URL` | `http://127.0.0.1:4000` | worker |
| `TARGET_TIMEOUT_MS` | `5000` | worker |
| `RETRY_ATTEMPTS` | `5` | api (job defaults) |
| `RETRY_BACKOFF_MS` | `2000` | api (job defaults) |
| `RETRY_JITTER` | `0.5` | api (job defaults) |
| `PORT` | `3000` / `4000` | api / fake target |
| `LOG_LEVEL` | `info` | all |

## Tests

```sh
pnpm typecheck
pnpm test        # needs Redis: docker compose up -d
```

The integration tests run against a real Redis and the fake target, one isolated key prefix per test. They cover a healthy delivery, retries on transient errors, a lost acknowledgement, duplicate publishing, re-delivery of an already delivered event, a permanent error going straight to the DLQ, attempts running out, and replaying a dead letter (twice). CI runs the same suite against a Redis service container.

## Trade-offs and limits

- **The DLQ write happens in the `failed` listener.** If Redis is unavailable at that moment, the letter is not written. The job still stays in the main queue's failed set (`removeOnFail: false`), which is the backstop. A stricter design would write the letter inside the processor before rethrowing.
- **The local idempotency record has a TTL** (7 days in [`src/bin/worker.ts`](src/bin/worker.ts)). An event replayed after that relies on the target honoring the `Idempotency-Key`.
- **Check-then-act on the idempotency store is not atomic.** Two workers can deliver the same event concurrently if it exists as two jobs at the same moment. The target-side key covers that window; a lock (`SET NX` with expiry) would narrow it further.
- **Republishing an event that already failed does nothing.** The event id is the `jobId`, and failed jobs are kept, so the API answers `202` but no new job is created. A corrected payload sent with the same id is dropped too. Today the way back is `pnpm dlq replay`, which reuses the original payload.
- **The API does not fail fast when Redis is down.** `POST /events` hangs instead of returning `503`, and the job may still be created after Redis comes back, when the client has already given up.
- **No protection against a dual write.** The API only writes to the queue. A producer that also saves to its own database can commit one and lose the other; a transactional outbox closes that gap and is out of scope here.
- **Not included:** metrics, tracing export, authentication on the API, or a UI for the DLQ. The goal is a readable reference, not a product.

## License

[MIT](LICENSE)
