import { startApi } from '../api.ts';
import { redisConnection, retryPolicyFromEnv } from '../config.ts';
import { createLogger } from '../logger.ts';
import { createQueues } from '../queues.ts';

const logger = createLogger();
const queues = createQueues({ connection: redisConnection(), retryPolicy: retryPolicyFromEnv() });
const api = await startApi({ queues, logger, port: Number(process.env.PORT ?? 3000) });
logger.info({ url: api.url }, 'api listening');

for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.once(signal, async () => {
    await api.close();
    await queues.close();
  });
}
