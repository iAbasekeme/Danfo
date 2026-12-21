import { createDb } from '@danfo/shared';
import { DueJobPromoter } from './due-job-promoter.js';
import { LeaseReaper } from './lease-reaper.js';
import { OutboxRelay } from './outbox-relay.js';

async function main() {
  const databaseUrl =
    process.env.DATABASE_URL ?? 'postgres://danfo:danfo@localhost:5439/danfo';
  const rabbitUrl =
    process.env.RABBITMQ_URL ?? 'amqp://danfo:danfo@localhost:5672';
  const pollIntervalMs = Number(process.env.OUTBOX_POLL_INTERVAL_MS ?? 250);
  const batchSize = Number(process.env.OUTBOX_BATCH_SIZE ?? 50);
  const reaperIntervalMs = Number(process.env.REAPER_POLL_INTERVAL_MS ?? 500);

  const dbHandle = createDb(databaseUrl);

  const promoter = new DueJobPromoter({
    db: dbHandle.db,
    pollIntervalMs,
    batchSize,
  });

  const reaper = new LeaseReaper({
    db: dbHandle.db,
    pollIntervalMs: reaperIntervalMs,
    batchSize,
  });

  const relay = new OutboxRelay({
    db: dbHandle.db,
    rabbitUrl,
    pollIntervalMs,
    batchSize,
  });

  const shutdown = async (signal: string) => {
    console.log(`[danfo:scheduler] Received ${signal}, shutting down...`);
    await Promise.all([promoter.stop(), reaper.stop(), relay.stop()]);
    await dbHandle.close();
    process.exit(0);
  };

  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));

  promoter.start();
  reaper.start();
  await relay.start();
}

main().catch((err) => {
  console.error('[danfo:scheduler] Fatal error:', err);
  process.exit(1);
});
