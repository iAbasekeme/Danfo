import { DanfoWorker } from '@danfo/sdk';

const queue = process.env.CHAOS_QUEUE ?? 'chaos-test';
const rabbitUrl = process.env.RABBITMQ_URL ?? 'amqp://danfo:danfo@localhost:5672';
const databaseUrl =
  process.env.DATABASE_URL ?? 'postgres://danfo:danfo@localhost:5439/danfo';
const redisUrl = process.env.REDIS_URL ?? 'redis://localhost:6389';
const workerId = process.env.WORKER_ID ?? `chaos-worker-${process.pid}`;
const workMs = Number(process.env.WORK_MS ?? 600);
const prefetch = Number(process.env.PREFETCH ?? 3);

async function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function main() {
  const worker = new DanfoWorker({
    queue,
    rabbitUrl,
    databaseUrl,
    redisUrl,
    workerId,
    prefetch,
    heartbeatIntervalMs: 500,
    heartbeatTtlMs: 2_000,
    handler: async (job) => {
      await sleep(workMs);
      return {
        processedBy: workerId,
        attempt: job.attempt,
        idx: job.payload.idx,
      };
    },
  });

  await worker.start();
  console.log(`READY:${workerId}`);

  const shutdown = async () => {
    await worker.stop();
    process.exit(0);
  };
  process.on('SIGINT', () => void shutdown());
  process.on('SIGTERM', () => void shutdown());
}

main().catch((err) => {
  console.error(`[chaos-worker:${workerId}] Fatal:`, err);
  process.exit(1);
});
