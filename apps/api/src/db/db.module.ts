import {
  Global,
  Inject,
  Module,
  type OnModuleDestroy,
} from '@nestjs/common';
import { createDb, type DbHandle } from '@danfo/shared';

export const DANFO_DB_HANDLE = Symbol('DANFO_DB_HANDLE');
export const DANFO_DB = Symbol('DANFO_DB');

@Global()
@Module({
  providers: [
    {
      provide: DANFO_DB_HANDLE,
      useFactory: (): DbHandle => {
        const databaseUrl =
          process.env.DATABASE_URL ?? 'postgres://danfo:danfo@localhost:5432/danfo';
        return createDb(databaseUrl);
      },
    },
    {
      provide: DANFO_DB,
      inject: [DANFO_DB_HANDLE],
      useFactory: (handle: DbHandle) => handle.db,
    },
  ],
  exports: [DANFO_DB, DANFO_DB_HANDLE],
})
export class DbModule implements OnModuleDestroy {
  constructor(@Inject(DANFO_DB_HANDLE) private readonly handle: DbHandle) {}

  async onModuleDestroy(): Promise<void> {
    await this.handle.close();
  }
}
