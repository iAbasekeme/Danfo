import 'reflect-metadata';
import { ValidationPipe } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { initTracing } from '@danfo/shared';
import { AppModule } from './app.module.js';

async function bootstrap() {
  initTracing({ serviceName: 'danfo-api' });

  const app = await NestFactory.create(AppModule);
  app.useGlobalPipes(
    new ValidationPipe({
      whitelist: true,
      forbidNonWhitelisted: true,
      transform: true,
    }),
  );
  app.enableShutdownHooks();

  const port = Number(process.env.PORT ?? 3000);
  await app.listen(port);
  console.log(`[danfo:api] Listening on http://localhost:${port}`);
}

bootstrap().catch((err) => {
  console.error('[danfo:api] Failed to start:', err);
  process.exit(1);
});
