import { createDb } from '@danfo/shared';
import { OutboxRelay } from './outbox-relay.js';

async function main() {
  const databaseUrl =
    process.env.DATABASE_URL ?? 'postgres://danfo:danfo@localhost:5439/danfo';
  const rabbitUrl =
    process.env.RABBITMQ_URL ?? 'amqp://danfo:danfo@localhost:5672';
  const pollIntervalMs = Number(process.env.OUTBOX_POLL_INTERVAL_MS ?? 250);
  const batchSize = Number(process.env.OUTBOX_BATCH_SIZE ?? 50);

  const dbHandle = createDb(databaseUrl);
  const relay = new OutboxRelay({
    db: dbHandle.db,
    rabbitUrl,
    pollIntervalMs,
    batchSize,
  });

  const shutdown = async (signal: string) => {
    console.log(`[danfo:scheduler] Received ${signal}, shutting down...`);
    await relay.stop();
    await dbHandle.close();
    process.exit(0);
  };

  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));

  await relay.start();
}

main().catch((err) => {
  console.error('[danfo:scheduler] Fatal error:', err);
  process.exit(1);
});
