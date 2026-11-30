import { UnrecoverableError } from 'bullmq';
import { describe, expect, it } from 'vitest';
import { idempotencyKeyFor, parseIntegrationEvent } from '../src/events.ts';
import { isTransientStatus, TransientDeliveryError } from '../src/target-client.ts';
import { isFinalFailure } from '../src/worker.ts';

describe('error classification', () => {
  it.each([408, 425, 429, 500, 502, 503, 504])('treats %i as transient', (status) => {
    expect(isTransientStatus(status)).toBe(true);
  });

  it.each([400, 401, 403, 404, 409, 422])('treats %i as permanent', (status) => {
    expect(isTransientStatus(status)).toBe(false);
  });

  it('finishes a job on a permanent error regardless of attempts left', () => {
    expect(isFinalFailure({ attemptsMade: 1, opts: { attempts: 5 } }, new UnrecoverableError('400'))).toBe(true);
  });

  it('keeps retrying a transient error until attempts run out', () => {
    expect(isFinalFailure({ attemptsMade: 2, opts: { attempts: 5 } }, new TransientDeliveryError('503'))).toBe(false);
    expect(isFinalFailure({ attemptsMade: 5, opts: { attempts: 5 } }, new TransientDeliveryError('503'))).toBe(true);
  });
});

describe('events', () => {
  it('derives the idempotency key from the business event', () => {
    expect(idempotencyKeyFor({ type: 'contract.signed', id: 'evt-1' })).toBe('contract.signed:evt-1');
  });

  it('rejects malformed events with a reason', () => {
    expect(parseIntegrationEvent(null)).toEqual({ error: 'body must be a JSON object' });
    expect(parseIntegrationEvent({ id: 'evt-1', type: 'contract.signed', contractId: 'c-1' })).toEqual({
      error: 'correlationId must be a non-empty string',
    });
    expect(parseIntegrationEvent({ id: 'evt-1', type: 'other', contractId: 'c-1', correlationId: 'x' })).toEqual({
      error: 'type must be "contract.signed"',
    });
  });

  it('rejects IDs that cannot be BullMQ job IDs', () => {
    expect(parseIntegrationEvent({ id: 'evt:1', type: 'contract.signed', contractId: 'c-1', correlationId: 'x' })).toEqual({
      error: 'id may only contain letters, digits, "_", "." and "-"',
    });
  });

  it('accepts a valid event and defaults the payload', () => {
    expect(parseIntegrationEvent({ id: 'evt-1', type: 'contract.signed', contractId: 'c-1', correlationId: 'x' })).toEqual({
      id: 'evt-1',
      type: 'contract.signed',
      contractId: 'c-1',
      correlationId: 'x',
      payload: {},
    });
  });
});
