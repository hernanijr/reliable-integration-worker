import type { Redis } from 'ioredis';

/**
 * Remembers which business events were already delivered.
 *
 * This is the local half of idempotency: it skips the call entirely for known events.
 * It cannot close the gap between "the target applied it" and "we recorded it"
 * (a crash or timeout in between), which is why the same key is also sent to the target.
 */
export interface IdempotencyStore {
  wasDelivered(key: string): Promise<boolean>;
  markDelivered(key: string, documentId: string): Promise<void>;
}

export function createRedisIdempotencyStore(redis: Redis, options: { prefix: string; ttlSeconds: number }): IdempotencyStore {
  const redisKey = (key: string) => `${options.prefix}:delivered:${key}`;

  return {
    async wasDelivered(key) {
      return (await redis.exists(redisKey(key))) === 1;
    },
    async markDelivered(key, documentId) {
      await redis.set(redisKey(key), documentId, 'EX', options.ttlSeconds);
    },
  };
}
