import { startFakeTarget } from '../fake-target.ts';
import { createLogger } from '../logger.ts';

const logger = createLogger();
const target = await startFakeTarget({ port: Number(process.env.PORT ?? 4000), slowAckDelayMs: 8_000 });
logger.info({ url: target.url }, 'fake target listening; send SIGUSR2 to recover from "down"');

process.on('SIGUSR2', () => {
  target.recover();
  logger.info('fake target recovered');
});
for (const signal of ['SIGINT', 'SIGTERM'] as const) process.once(signal, () => void target.close());
