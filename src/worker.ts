import { UnrecoverableError, Worker, type ConnectionOptions, type Job } from 'bullmq';
import { idempotencyKeyFor, type IntegrationEvent } from './events.ts';
import type { IdempotencyStore } from './idempotency-store.ts';
import type { Logger } from './logger.ts';
import { INTEGRATION_QUEUE, type DeadLetter, type Queues } from './queues.ts';
import type { TargetClient } from './target-client.ts';

export interface WorkerDependencies {
  connection: ConnectionOptions;
  prefix?: string;
  queues: Queues;
  target: TargetClient;
  store: IdempotencyStore;
  logger: Logger;
  concurrency?: number;
}

export type DeliveryOutcome =
  | { status: 'delivered'; documentId: string; replayedByTarget: boolean }
  | { status: 'skipped'; reason: 'already-delivered' };

/** A job is finished for good when the error is permanent or no attempts are left. */
export function isFinalFailure(job: Pick<Job, 'attemptsMade' | 'opts'>, error: Error): boolean {
  return error instanceof UnrecoverableError || error.name === 'UnrecoverableError' || job.attemptsMade >= (job.opts.attempts ?? 1);
}

export function createIntegrationWorker(deps: WorkerDependencies) {
  const { target, store, queues } = deps;

  const worker = new Worker<IntegrationEvent, DeliveryOutcome>(
    INTEGRATION_QUEUE,
    async (job) => {
      const event = job.data;
      const key = idempotencyKeyFor(event);
      const log = deps.logger.child({ correlationId: event.correlationId, jobId: job.id, attempt: job.attemptsMade + 1, idempotencyKey: key });

      if (await store.wasDelivered(key)) {
        log.info('event already delivered, skipping');
        return { status: 'skipped', reason: 'already-delivered' };
      }

      log.info('delivering event');
      const result = await target.deliver(event, key);
      await store.markDelivered(key, result.documentId);
      log.info({ documentId: result.documentId, replayedByTarget: result.replayed }, 'event delivered');

      return { status: 'delivered', documentId: result.documentId, replayedByTarget: result.replayed };
    },
    {
      connection: deps.connection,
      concurrency: deps.concurrency ?? 5,
      ...(deps.prefix ? { prefix: deps.prefix } : {}),
    },
  );

  worker.on('failed', (job, error) => {
    if (!job) return;
    const log = deps.logger.child({ correlationId: job.data.correlationId, jobId: job.id, attempt: job.attemptsMade });

    if (!isFinalFailure(job, error)) {
      log.warn({ err: error }, 'attempt failed, will retry with backoff');
      return;
    }

    const permanent = error.name === 'UnrecoverableError';
    const letter: DeadLetter = {
      event: job.data,
      sourceJobId: job.id ?? '',
      reason: error.message,
      attemptsMade: job.attemptsMade,
      permanent,
      failedAt: new Date().toISOString(),
    };
    // The source job ID doubles as the DLQ job ID, so a repeated failed event cannot create two letters.
    queues.deadLetter
      .add('dead-letter', letter, { ...(job.id ? { jobId: job.id } : {}), removeOnComplete: false, removeOnFail: false })
      .then(() => log.error({ err: error, permanent }, 'event moved to the dead letter queue'))
      // If the DLQ write itself fails, the job is still in the main queue's failed set.
      .catch((dlqError: unknown) => log.error({ err: dlqError }, 'could not write to the dead letter queue'));
  });

  worker.on('error', (error) => deps.logger.error({ err: error }, 'worker error'));

  return worker;
}
