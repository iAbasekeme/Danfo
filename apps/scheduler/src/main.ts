import { createDb, initTracing, shutdownTracing } from '@danfo/shared';
import { CronDispatcher } from './cron-dispatcher.js';
import { DueJobPromoter } from './due-job-promoter.js';
import { LeaseReaper } from './lease-reaper.js';
import { RedisLeaderElection } from './leader-election.js';
import { OutboxRelay } from './outbox-relay.js';

async function main() {
  initTracing({ serviceName: 'danfo-scheduler' });

  const databaseUrl =
    process.env.DATABASE_URL ?? 'postgres://danfo:danfo@localhost:5439/danfo';
  const rabbitUrl =
    process.env.RABBITMQ_URL ?? 'amqp://danfo:danfo@localhost:5672';
  const redisUrl = process.env.REDIS_URL ?? 'redis://localhost:6389';
  const pollIntervalMs = Number(process.env.OUTBOX_POLL_INTERVAL_MS ?? 250);
  const batchSize = Number(process.env.OUTBOX_BATCH_SIZE ?? 50);
  const reaperIntervalMs = Number(process.env.REAPER_POLL_INTERVAL_MS ?? 500);
  const cronIntervalMs = Number(process.env.CRON_POLL_INTERVAL_MS ?? 500);
  const leaderTtlMs = Number(process.env.LEADER_TTL_MS ?? 10_000);
  const instanceId = process.env.SCHEDULER_ID;

  const dbHandle = createDb(databaseUrl);

  const cronDispatcher = new CronDispatcher({
    db: dbHandle.db,
    pollIntervalMs: cronIntervalMs,
    batchSize,
  });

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

  const election = new RedisLeaderElection({
    redisUrl,
    ttlMs: leaderTtlMs,
    instanceId,
    onAcquire: async () => {
      cronDispatcher.start();
      promoter.start();
      reaper.start();
      await relay.start();
    },
    onLose: async () => {
      await Promise.all([
        cronDispatcher.stop(),
        promoter.stop(),
        reaper.stop(),
        relay.stop(),
      ]);
    },
  });

  const shutdown = async (signal: string) => {
    console.log(
      `[danfo:scheduler:${election.instanceId}] Received ${signal}, shutting down...`,
    );
    await election.stop();
    await dbHandle.close();
    await shutdownTracing();
    process.exit(0);
  };

  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));

  election.start();
}

main().catch((err) => {
  console.error('[danfo:scheduler] Fatal error:', err);
  process.exit(1);
});
