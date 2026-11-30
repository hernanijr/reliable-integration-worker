import { redisConnection } from '../config.ts';
import { listDeadLetters, replayDeadLetter } from '../dead-letter.ts';
import { createQueues } from '../queues.ts';

const [command, jobId] = process.argv.slice(2);
const queues = createQueues({ connection: redisConnection() });

try {
  if (command === 'list') {
    console.log(JSON.stringify(await listDeadLetters(queues), null, 2));
  } else if (command === 'replay' && jobId) {
    console.log(JSON.stringify(await replayDeadLetter(queues, jobId)));
  } else {
    console.error('usage: pnpm dlq list | pnpm dlq replay <job-id>');
    process.exitCode = 1;
  }
} finally {
  await queues.close();
}
