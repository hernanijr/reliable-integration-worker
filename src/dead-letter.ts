import type { Queues } from './queues.ts';

export interface ReplayResult {
  dlqJobId: string;
  newJobId: string;
}

/**
 * Sends a dead letter back to the main queue after the cause was fixed.
 *
 * Safe to run more than once: the event keeps its business idempotency key,
 * so an event that was delivered in the meantime is skipped instead of applied twice.
 */
export async function replayDeadLetter(queues: Queues, dlqJobId: string): Promise<ReplayResult> {
  const letter = await queues.deadLetter.getJob(dlqJobId);
  if (!letter) throw new Error(`dead letter ${dlqJobId} not found`);

  // A new job ID: the original job still exists in the failed set and would block a plain re-add.
  const newJobId = `${letter.data.event.id}-replay-${Date.now()}`;
  await queues.integration.add('deliver', letter.data.event, { jobId: newJobId });
  await letter.remove();

  return { dlqJobId, newJobId };
}

export async function listDeadLetters(queues: Queues) {
  const jobs = await queues.deadLetter.getJobs(['waiting', 'delayed', 'prioritized']);
  return jobs.map((job) => ({ id: job.id, ...job.data }));
}
