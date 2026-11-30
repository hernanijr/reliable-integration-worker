import { afterEach, describe, expect, it } from 'vitest';
import { replayDeadLetter } from '../src/dead-letter.ts';
import { idempotencyKeyFor } from '../src/events.ts';
import { settled, startHarness, waitFor, type Harness } from './harness.ts';

let harness: Harness | undefined;
afterEach(async () => {
  await harness?.close();
  harness = undefined;
});

async function deadLetter(h: Harness, jobId: string) {
  return waitFor(() => h.queues.deadLetter.getJob(jobId));
}

describe('delivery', () => {
  it('delivers a healthy event once', async () => {
    harness = await startHarness();
    const event = harness.event('ok');
    await harness.queues.publish(event);

    const { job, state } = await settled(harness, event.id);

    expect(state).toBe('completed');
    expect(job.returnvalue).toMatchObject({ status: 'delivered', replayedByTarget: false });
    expect(harness.target.documents).toHaveLength(1);
    expect(harness.target.documents[0]).toMatchObject({
      contractId: event.contractId,
      idempotencyKey: idempotencyKeyFor(event),
      correlationId: event.correlationId,
    });
  });

  it('retries transient failures with backoff and creates a single document', async () => {
    harness = await startHarness({ attempts: 5 });
    const event = harness.event('flaky');
    await harness.queues.publish(event);

    const { job, state } = await settled(harness, event.id);

    expect(state).toBe('completed');
    expect(job.attemptsMade).toBe(3);
    expect(harness.target.requests.map((request) => request.status)).toEqual([503, 503, 201]);
    expect(harness.target.documents).toHaveLength(1);
  });

  it('survives a lost acknowledgement: the retry reuses the idempotency key and the target does not apply it twice', async () => {
    harness = await startHarness();
    const event = harness.event('slow-ack');
    await harness.queues.publish(event);

    const { job, state } = await settled(harness, event.id);

    expect(state).toBe('completed');
    expect(job.returnvalue).toMatchObject({ status: 'delivered', replayedByTarget: true });
    expect(harness.target.documents).toHaveLength(1);
    expect(new Set(harness.target.requests.map((request) => request.idempotencyKey)).size).toBe(1);
  });

  it('skips an event that was already delivered, even when it arrives as a new job', async () => {
    harness = await startHarness();
    const event = harness.event('ok');
    await harness.queues.publish(event);
    await settled(harness, event.id);

    // The same business event republished under another job ID, e.g. by an upstream retry.
    await harness.queues.integration.add('deliver', event, { jobId: `${event.id}-republished` });
    const { job } = await settled(harness, `${event.id}-republished`);

    expect(job.returnvalue).toEqual({ status: 'skipped', reason: 'already-delivered' });
    expect(harness.target.requests).toHaveLength(1);
    expect(harness.target.documents).toHaveLength(1);
  });

  it('creates one job when the publisher sends the same event twice', async () => {
    harness = await startHarness({ startWorker: false });
    const event = harness.event('ok');

    const [first, second] = await Promise.all([harness.queues.publish(event), harness.queues.publish(event)]);

    expect(first.id).toBe(second.id);
    expect(await harness.queues.integration.getJobCountByTypes('waiting')).toBe(1);
  });
});

describe('dead letter queue', () => {
  it('sends a permanent error to the DLQ on the first attempt, without retrying', async () => {
    harness = await startHarness({ attempts: 5 });
    const event = harness.event('reject');
    await harness.queues.publish(event);

    const letter = await deadLetter(harness, event.id);

    expect(letter.data).toMatchObject({ permanent: true, attemptsMade: 1, sourceJobId: event.id, event });
    expect(letter.data.reason).toContain('400');
    expect(harness.target.requests).toHaveLength(1);
    expect(harness.target.documents).toHaveLength(0);
  });

  it('sends an event to the DLQ after the last transient failure', async () => {
    harness = await startHarness({ attempts: 3 });
    const event = harness.event('down');
    await harness.queues.publish(event);

    const letter = await deadLetter(harness, event.id);

    expect(letter.data).toMatchObject({ permanent: false, attemptsMade: 3 });
    expect(harness.target.requests.map((request) => request.status)).toEqual([503, 503, 503]);
    // The failed job also stays in the main queue as a backstop.
    expect((await settled(harness, event.id)).state).toBe('failed');
  });

  it('replays a dead letter after the target recovers, and a second replay changes nothing', async () => {
    harness = await startHarness({ attempts: 2 });
    const event = harness.event('down');
    await harness.queues.publish(event);
    await deadLetter(harness, event.id);

    harness.target.recover();
    const { newJobId } = await replayDeadLetter(harness.queues, event.id);
    const replayed = await settled(harness, newJobId);

    expect(replayed.state).toBe('completed');
    expect(harness.target.documents).toHaveLength(1);
    expect(await harness.queues.deadLetter.getJob(event.id)).toBeUndefined();

    // Replaying the same event again, e.g. by an operator who did not see the first replay.
    await harness.queues.integration.add('deliver', event, { jobId: `${event.id}-replay-again` });
    const again = await settled(harness, `${event.id}-replay-again`);
    expect(again.job.returnvalue).toEqual({ status: 'skipped', reason: 'already-delivered' });
    expect(harness.target.documents).toHaveLength(1);
  });
});
