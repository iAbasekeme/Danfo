import {
  Global,
  Inject,
  Module,
  type OnModuleDestroy,
} from '@nestjs/common';
import { Redis } from 'ioredis';
import { createDb, type DbHandle } from '@danfo/shared';

export const DANFO_DB_HANDLE = Symbol('DANFO_DB_HANDLE');
export const DANFO_DB = Symbol('DANFO_DB');
export const DANFO_REDIS = Symbol('DANFO_REDIS');

@Global()
@Module({
  providers: [
    {
      provide: DANFO_DB_HANDLE,
      useFactory: (): DbHandle => {
        const databaseUrl =
          process.env.DATABASE_URL ?? 'postgres://danfo:danfo@localhost:5439/danfo';
        return createDb(databaseUrl);
      },
    },
    {
      provide: DANFO_DB,
      inject: [DANFO_DB_HANDLE],
      useFactory: (handle: DbHandle) => handle.db,
    },
    {
      provide: DANFO_REDIS,
      useFactory: (): Redis => {
        const redisUrl = process.env.REDIS_URL ?? 'redis://localhost:6389';
        return new Redis(redisUrl, {
          maxRetriesPerRequest: 2,
          enableReadyCheck: true,
        });
      },
    },
  ],
  exports: [DANFO_DB, DANFO_DB_HANDLE, DANFO_REDIS],
})
export class DbModule implements OnModuleDestroy {
  constructor(
    @Inject(DANFO_DB_HANDLE) private readonly handle: DbHandle,
    @Inject(DANFO_REDIS) private readonly redis: Redis,
  ) {}

  async onModuleDestroy(): Promise<void> {
    await Promise.all([this.redis.quit(), this.handle.close()]);
  }
}
