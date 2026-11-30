import { UnrecoverableError } from 'bullmq';
import type { IntegrationEvent } from './events.ts';

/** A failure worth retrying: the next attempt may succeed without any change. */
export class TransientDeliveryError extends Error {
  override name = 'TransientDeliveryError';
}

export interface DeliveryResult {
  documentId: string;
  /** True when the target recognized the idempotency key and did not apply the effect again. */
  replayed: boolean;
}

export interface TargetClient {
  deliver(event: IntegrationEvent, idempotencyKey: string): Promise<DeliveryResult>;
}

/**
 * Transient: timeouts, rate limiting, and server errors.
 * Permanent: every other 4xx. Retrying a rejected payload only burns attempts.
 */
export function isTransientStatus(status: number): boolean {
  return status === 408 || status === 425 || status === 429 || status >= 500;
}

export function createTargetClient(options: { baseUrl: string; timeoutMs: number }): TargetClient {
  return {
    async deliver(event, idempotencyKey) {
      let response: Response;
      try {
        response = await fetch(new URL('/documents', options.baseUrl), {
          method: 'POST',
          headers: {
            'content-type': 'application/json',
            'idempotency-key': idempotencyKey,
            'x-correlation-id': event.correlationId,
          },
          body: JSON.stringify({ contractId: event.contractId, ...event.payload }),
          signal: AbortSignal.timeout(options.timeoutMs),
        });
      } catch (error) {
        // Network errors and our own timeout: the target may or may not have applied the request.
        // Retrying is safe because the same idempotency key goes with every attempt.
        throw new TransientDeliveryError(`request failed: ${(error as Error).name}: ${(error as Error).message}`, { cause: error });
      }

      if (response.ok) {
        const body = (await response.json()) as { documentId: string };
        return { documentId: body.documentId, replayed: response.headers.get('idempotent-replay') === 'true' };
      }

      const detail = `target responded ${response.status}: ${await response.text()}`;
      if (isTransientStatus(response.status)) throw new TransientDeliveryError(detail);
      throw new UnrecoverableError(detail);
    },
  };
}
