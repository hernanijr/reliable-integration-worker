import { Redis } from 'ioredis';
import { redisConnection, retryPolicyFromEnv } from '../config.ts';
import { createRedisIdempotencyStore } from '../idempotency-store.ts';
import { createLogger } from '../logger.ts';
import { createQueues } from '../queues.ts';
import { createTargetClient } from '../target-client.ts';
import { createIntegrationWorker } from '../worker.ts';

const logger = createLogger();
const connection = redisConnection();
const redis = new Redis(connection);
const queues = createQueues({ connection, retryPolicy: retryPolicyFromEnv() });
const worker = createIntegrationWorker({
  connection,
  queues,
  logger,
  store: createRedisIdempotencyStore(redis, { prefix: 'integration', ttlSeconds: 7 * 24 * 3600 }),
  target: createTargetClient({
    baseUrl: process.env.TARGET_URL ?? 'http://127.0.0.1:4000',
    timeoutMs: Number(process.env.TARGET_TIMEOUT_MS ?? 5_000),
  }),
});
logger.info('worker started');

for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  // Let in-flight jobs finish before closing connections.
  process.once(signal, async () => {
    await worker.close();
    await queues.close();
    redis.disconnect();
  });
}
