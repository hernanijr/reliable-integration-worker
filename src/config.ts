import type { RetryPolicy } from './queues.ts';

/** Concrete options accepted both by ioredis and by BullMQ's connection option. */
export interface RedisConnection {
  host: string;
  port: number;
  password?: string;
  maxRetriesPerRequest: null;
}

export function redisConnection(url = process.env.REDIS_URL ?? 'redis://127.0.0.1:6379'): RedisConnection {
  const parsed = new URL(url);
  return {
    host: parsed.hostname,
    port: Number(parsed.port || 6379),
    ...(parsed.password ? { password: decodeURIComponent(parsed.password) } : {}),
    // Required by BullMQ workers: blocking commands must not be cut short by ioredis retries.
    maxRetriesPerRequest: null,
  };
}

export function retryPolicyFromEnv(): RetryPolicy {
  return {
    attempts: Number(process.env.RETRY_ATTEMPTS ?? 5),
    backoffDelayMs: Number(process.env.RETRY_BACKOFF_MS ?? 2_000),
    jitter: Number(process.env.RETRY_JITTER ?? 0.5),
  };
}
