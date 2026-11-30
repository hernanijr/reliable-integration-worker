/** A business event that must reach the external system exactly once in effect. */
export interface IntegrationEvent {
  /** Stable business identity of the event, e.g. the ID emitted by the source system. */
  id: string;
  type: 'contract.signed';
  contractId: string;
  correlationId: string;
  payload: Record<string, unknown>;
}

/**
 * The idempotency key is derived from the business event, not from the queue job:
 * the same event published twice, or replayed from the DLQ, gets the same key.
 */
export function idempotencyKeyFor(event: Pick<IntegrationEvent, 'type' | 'id'>): string {
  return `${event.type}:${event.id}`;
}

export function parseIntegrationEvent(input: unknown): IntegrationEvent | { error: string } {
  if (typeof input !== 'object' || input === null) return { error: 'body must be a JSON object' };
  const value = input as Record<string, unknown>;

  for (const field of ['id', 'contractId', 'correlationId'] as const) {
    if (typeof value[field] !== 'string' || value[field] === '') return { error: `${field} must be a non-empty string` };
  }
  // The event ID becomes the BullMQ job ID, which cannot contain ':'.
  if (!/^[A-Za-z0-9_.-]{1,128}$/.test(value.id as string)) return { error: 'id may only contain letters, digits, "_", "." and "-"' };
  if (value.type !== 'contract.signed') return { error: 'type must be "contract.signed"' };
  if (value.payload !== undefined && (typeof value.payload !== 'object' || value.payload === null || Array.isArray(value.payload))) {
    return { error: 'payload must be an object' };
  }

  return {
    id: value.id as string,
    type: 'contract.signed',
    contractId: value.contractId as string,
    correlationId: value.correlationId as string,
    payload: (value.payload as Record<string, unknown> | undefined) ?? {},
  };
}
