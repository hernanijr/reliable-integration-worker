import { afterEach, describe, expect, it } from 'vitest';
import { startApi } from '../src/api.ts';
import { settled, startHarness, type Harness } from './harness.ts';

let harness: Harness | undefined;
let api: Awaited<ReturnType<typeof startApi>> | undefined;
afterEach(async () => {
  await api?.close();
  await harness?.close();
  api = undefined;
  harness = undefined;
});

const post = (url: string, body: unknown, headers: Record<string, string> = {}) =>
  fetch(`${url}/events`, { method: 'POST', headers: { 'content-type': 'application/json', ...headers }, body: JSON.stringify(body) });

describe('api', () => {
  it('accepts an event with 202 and the worker delivers it with the caller correlation ID', async () => {
    harness = await startHarness();
    api = await startApi({ queues: harness.queues, logger: (await import('pino')).pino({ level: 'silent' }) });

    const response = await post(api.url, { id: 'evt-api-1', type: 'contract.signed', contractId: 'c-1', payload: { simulate: 'ok' } }, { 'x-correlation-id': 'corr-123' });

    expect(response.status).toBe(202);
    expect(await response.json()).toEqual({ jobId: 'evt-api-1', correlationId: 'corr-123' });
    expect((await settled(harness, 'evt-api-1')).state).toBe('completed');
    expect(harness.target.documents[0]?.correlationId).toBe('corr-123');
  });

  it('rejects invalid events with 400 and enqueues nothing', async () => {
    harness = await startHarness({ startWorker: false });
    api = await startApi({ queues: harness.queues, logger: (await import('pino')).pino({ level: 'silent' }) });

    const invalid = await post(api.url, { id: 'evt-api-2', type: 'unknown', contractId: 'c-1' });
    const malformed = await fetch(`${api.url}/events`, { method: 'POST', body: '{not json' });

    expect(invalid.status).toBe(400);
    expect(await invalid.json()).toEqual({ error: 'type must be "contract.signed"' });
    expect(malformed.status).toBe(400);
    expect(await harness.queues.integration.getJobCountByTypes('waiting', 'delayed')).toBe(0);
  });
});
