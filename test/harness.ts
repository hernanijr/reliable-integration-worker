import { randomUUID } from 'node:crypto';
import { Redis } from 'ioredis';
import { pino } from 'pino';
import { redisConnection } from '../src/config.ts';
import type { IntegrationEvent } from '../src/events.ts';
import { startFakeTarget, type Simulation } from '../src/fake-target.ts';
import { createRedisIdempotencyStore } from '../src/idempotency-store.ts';
import { createQueues } from '../src/queues.ts';
import { createTargetClient } from '../src/target-client.ts';
import { createIntegrationWorker } from '../src/worker.ts';

/** Starts an isolated stack (unique Redis prefix, fresh fake target) with fast retries. */
export async function startHarness(options: { attempts?: number; startWorker?: boolean } = {}) {
  const prefix = `test-${randomUUID()}`;
  const connection = redisConnection();
  const redis = new Redis(connection);
  const logger = pino({ level: process.env.TEST_LOG_LEVEL ?? 'silent' });
  const target = await startFakeTarget({ slowAckDelayMs: 600 });
  const queues = createQueues({
    connection,
    prefix,
    retryPolicy: { attempts: options.attempts ?? 3, backoffDelayMs: 20, jitter: 0.5 },
  });
  const store = createRedisIdempotencyStore(redis, { prefix, ttlSeconds: 3600 });
  const deps = {
    connection,
    prefix,
    queues,
    store,
    logger,
    target: createTargetClient({ baseUrl: target.url, timeoutMs: 200 }),
  };
  let worker = options.startWorker === false ? undefined : createIntegrationWorker(deps);

  return {
    prefix,
    queues,
    store,
    target,
    get worker() {
      return worker;
    },
    startWorker() {
      worker ??= createIntegrationWorker(deps);
      return worker;
    },
    event(simulate: Simulation, overrides: Partial<IntegrationEvent> = {}): IntegrationEvent {
      return {
        id: randomUUID(),
        type: 'contract.signed',
        contractId: `contract-${randomUUID().slice(0, 8)}`,
        correlationId: randomUUID(),
        payload: { simulate },
        ...overrides,
      };
    },
    async close() {
      await worker?.close();
      await queues.close();
      await target.close();
      const keys = await redis.keys(`${prefix}*`);
      if (keys.length > 0) await redis.del(...keys);
      redis.disconnect();
    },
  };
}

export type Harness = Awaited<ReturnType<typeof startHarness>>;

export async function waitFor<T>(probe: () => Promise<T | undefined> | T | undefined, { timeoutMs = 10_000, intervalMs = 25 } = {}): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const value = await probe();
    if (value !== undefined && value !== false) return value;
    await new Promise((resolve) => setTimeout(resolve, intervalMs));
  }
  throw new Error(`condition not met within ${timeoutMs} ms`);
}

/** Resolves when the job reaches a final state in the main queue. */
export async function settled(harness: Harness, jobId: string) {
  // Generous timeout: BullMQ can occasionally take a few seconds to promote a delayed retry.
  return waitFor(async () => {
    // Read the state first and the job after it: a job read before the state could be a stale
    // snapshot of the active job (no return value yet) paired with a newer "completed" state.
    const state = await harness.queues.integration.getJobState(jobId);
    if (state !== 'completed' && state !== 'failed') return undefined;
    const job = await harness.queues.integration.getJob(jobId);
    return job ? { job, state } : undefined;
  }, { timeoutMs: 18_000 });
}
