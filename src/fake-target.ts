import { randomUUID } from 'node:crypto';
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';

/**
 * A stand-in for an external system (an ERP, an e-signature platform...) that fails on purpose.
 * The `simulate` field in the request body picks the behavior, so every scenario is reproducible:
 *
 * - `ok`: creates the document.
 * - `flaky`: answers 503 to the first two attempts, then succeeds.
 * - `slow-ack`: applies the first request but answers after the client gave up (lost acknowledgement).
 * - `reject`: answers 400, as for an invalid payload.
 * - `down`: answers 503 until `recover()` is called.
 *
 * Like many real APIs, it honors an `Idempotency-Key` header: a repeated key returns the original
 * document instead of creating a new one.
 */
export type Simulation = 'ok' | 'flaky' | 'slow-ack' | 'reject' | 'down';

export interface CreatedDocument {
  documentId: string;
  contractId: string;
  idempotencyKey: string;
  correlationId: string | undefined;
}

export interface FakeTarget {
  url: string;
  /** Every document actually created: the "effects" a test can count. */
  documents: CreatedDocument[];
  /** Every request received, including failed and replayed ones. */
  requests: { idempotencyKey: string; simulate: Simulation; status: number }[];
  recover(): void;
  close(): Promise<void>;
}

export async function startFakeTarget(options: { port?: number; slowAckDelayMs?: number } = {}): Promise<FakeTarget> {
  const documents: CreatedDocument[] = [];
  const requests: FakeTarget['requests'] = [];
  const byKey = new Map<string, CreatedDocument>();
  const attemptsByKey = new Map<string, number>();
  let recovered = false;

  const server: Server = createServer(async (request: IncomingMessage, response: ServerResponse) => {
    if (request.method !== 'POST' || request.url !== '/documents') {
      response.writeHead(404).end();
      return;
    }

    const body = JSON.parse(await readBody(request)) as { contractId: string; simulate?: Simulation };
    const simulate = body.simulate ?? 'ok';
    const idempotencyKey = request.headers['idempotency-key'];
    const correlationId = header(request, 'x-correlation-id');
    if (typeof idempotencyKey !== 'string' || idempotencyKey === '') {
      return reply(response, 400, { error: 'Idempotency-Key header is required' });
    }

    const attempt = (attemptsByKey.get(idempotencyKey) ?? 0) + 1;
    attemptsByKey.set(idempotencyKey, attempt);
    const record = (status: number) => requests.push({ idempotencyKey, simulate, status });

    const existing = byKey.get(idempotencyKey);
    if (existing) {
      record(200);
      return reply(response, 200, { documentId: existing.documentId }, { 'idempotent-replay': 'true' });
    }

    if (simulate === 'reject') {
      record(400);
      return reply(response, 400, { error: 'contractId is not a valid contract' });
    }
    if ((simulate === 'flaky' && attempt <= 2) || (simulate === 'down' && !recovered)) {
      record(503);
      return reply(response, 503, { error: 'service unavailable' });
    }

    const document: CreatedDocument = { documentId: randomUUID(), contractId: body.contractId, idempotencyKey, correlationId };
    documents.push(document);
    byKey.set(idempotencyKey, document);

    if (simulate === 'slow-ack' && attempt === 1) {
      // The effect is applied, but the answer arrives after the client's timeout.
      await new Promise((resolve) => setTimeout(resolve, options.slowAckDelayMs ?? 1_000));
    }
    record(201);
    return reply(response, 201, { documentId: document.documentId });
  });

  await new Promise<void>((resolve) => server.listen(options.port ?? 0, '127.0.0.1', resolve));
  const { port } = server.address() as AddressInfo;

  return {
    url: `http://127.0.0.1:${port}`,
    documents,
    requests,
    recover() {
      recovered = true;
    },
    close: () =>
      new Promise((resolve, reject) => {
        server.closeAllConnections();
        server.close((error) => (error ? reject(error) : resolve()));
      }),
  };
}

function header(request: IncomingMessage, name: string): string | undefined {
  const value = request.headers[name];
  return Array.isArray(value) ? value[0] : value;
}

async function readBody(request: IncomingMessage): Promise<string> {
  const chunks: Buffer[] = [];
  for await (const chunk of request) chunks.push(chunk as Buffer);
  return Buffer.concat(chunks).toString('utf8') || '{}';
}

function reply(response: ServerResponse, status: number, body: unknown, headers: Record<string, string> = {}) {
  if (response.writableEnded || response.destroyed) return;
  response.writeHead(status, { 'content-type': 'application/json', ...headers }).end(JSON.stringify(body));
}
