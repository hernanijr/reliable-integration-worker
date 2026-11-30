import { Queue, type ConnectionOptions, type JobsOptions } from 'bullmq';
import type { IntegrationEvent } from './events.ts';

export interface DeadLetter {
  event: IntegrationEvent;
  /** ID of the job that failed for good, kept to trace it back in the main queue. */
  sourceJobId: string;
  reason: string;
  attemptsMade: number;
  permanent: boolean;
  failedAt: string;
}

export interface RetryPolicy {
  attempts: number;
  /** Base delay of the exponential backoff, in milliseconds. */
  backoffDelayMs: number;
  /** 0 to 1: how much of each delay is randomized, so retries from many jobs do not line up. */
  jitter: number;
}

export const defaultRetryPolicy: RetryPolicy = { attempts: 5, backoffDelayMs: 2_000, jitter: 0.5 };

export const INTEGRATION_QUEUE = 'integration';
export const DEAD_LETTER_QUEUE = 'integration-dlq';
export const JOB_NAME = 'deliver';

export function jobOptionsFor(policy: RetryPolicy): JobsOptions {
  return {
    attempts: policy.attempts,
    backoff: { type: 'exponential', delay: policy.backoffDelayMs, jitter: policy.jitter },
    removeOnComplete: { age: 24 * 3600, count: 1_000 },
    // Failed jobs stay in the main queue's failed set as a backstop to the DLQ.
    removeOnFail: false,
  };
}

export function createQueues(options: { connection: ConnectionOptions; prefix?: string; retryPolicy?: RetryPolicy }) {
  const base = { connection: options.connection, ...(options.prefix ? { prefix: options.prefix } : {}) };
  const integration = new Queue<IntegrationEvent>(INTEGRATION_QUEUE, {
    ...base,
    defaultJobOptions: jobOptionsFor(options.retryPolicy ?? defaultRetryPolicy),
  });
  const deadLetter = new Queue<DeadLetter>(DEAD_LETTER_QUEUE, base);

  return {
    integration,
    deadLetter,
    /**
     * Enqueue with the business event ID as the job ID: BullMQ ignores an add whose job ID
     * already exists, so a publisher that sends the same event twice creates one job.
     */
    publish(event: IntegrationEvent) {
      return integration.add(JOB_NAME, event, { jobId: event.id });
    },
    async close() {
      await Promise.all([integration.close(), deadLetter.close()]);
    },
  };
}

export type Queues = ReturnType<typeof createQueues>;
