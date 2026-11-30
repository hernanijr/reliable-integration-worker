import { randomUUID } from 'node:crypto';
import { createServer, type IncomingMessage, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { parseIntegrationEvent } from './events.ts';
import type { Logger } from './logger.ts';
import type { Queues } from './queues.ts';

const MAX_BODY_BYTES = 64 * 1024;

/**
 * The request path only records the intent and answers 202: the call to the external system
 * happens later, in the worker, so its instability never reaches the caller.
 */
export async function startApi(options: { queues: Queues; logger: Logger; port?: number }) {
  const { queues, logger } = options;

  const server: Server = createServer(async (request, response) => {
    const send = (status: number, body: unknown) =>
      response.writeHead(status, { 'content-type': 'application/json' }).end(JSON.stringify(body));

    if (request.method === 'GET' && request.url === '/health') return send(200, { status: 'ok' });
    if (request.method !== 'POST' || request.url !== '/events') return send(404, { error: 'not found' });

    let input: unknown;
    try {
      input = JSON.parse(await readBody(request));
    } catch {
      return send(400, { error: 'body must be valid JSON up to 64 KiB' });
    }

    // Accept the caller's correlation ID, or start one here.
    const headerId = request.headers['x-correlation-id'];
    if (typeof input === 'object' && input !== null && !('correlationId' in input)) {
      (input as Record<string, unknown>).correlationId = typeof headerId === 'string' && headerId !== '' ? headerId : randomUUID();
    }

    const event = parseIntegrationEvent(input);
    if ('error' in event) return send(400, { error: event.error });

    try {
      const job = await queues.publish(event);
      logger.info({ correlationId: event.correlationId, jobId: job.id }, 'event accepted');
      return send(202, { jobId: job.id, correlationId: event.correlationId });
    } catch (error) {
      logger.error({ err: error, correlationId: event.correlationId }, 'could not enqueue event');
      return send(503, { error: 'queue unavailable, retry later' });
    }
  });

  await new Promise<void>((resolve) => server.listen(options.port ?? 0, '127.0.0.1', resolve));
  const { port } = server.address() as AddressInfo;

  return {
    url: `http://127.0.0.1:${port}`,
    close: () =>
      new Promise<void>((resolve, reject) => {
        server.closeAllConnections();
        server.close((error) => (error ? reject(error) : resolve()));
      }),
  };
}

async function readBody(request: IncomingMessage): Promise<string> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of request) {
    size += (chunk as Buffer).length;
    if (size > MAX_BODY_BYTES) throw new Error('body too large');
    chunks.push(chunk as Buffer);
  }
  return Buffer.concat(chunks).toString('utf8');
}
