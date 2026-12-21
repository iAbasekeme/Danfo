import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { migrate } from 'drizzle-orm/node-postgres/migrator';
import { createDb } from './index.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const migrationsFolder = path.resolve(__dirname, '../../drizzle');

async function main() {
  const databaseUrl =
    process.env.DATABASE_URL ?? 'postgres://danfo:danfo@localhost:5432/danfo';

  const { db, close } = createDb(databaseUrl);
  try {
    console.log(`[danfo:migrate] Running migrations from ${migrationsFolder}...`);
    await migrate(db, { migrationsFolder });
    console.log('[danfo:migrate] Migrations complete.');
  } finally {
    await close();
  }
}

main().catch((err) => {
  console.error('[danfo:migrate] Migration failed:', err);
  process.exit(1);
});
