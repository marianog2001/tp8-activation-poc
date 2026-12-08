import { NestFactory } from '@nestjs/core';
import { MicroserviceOptions, Transport } from '@nestjs/microservices';
import { AppModule } from './app.module.js';

const brokers = (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(',');
const port = Number(process.env.PORT ?? 3000);

async function bootstrap(): Promise<void> {
  const app = await NestFactory.create(AppModule);

  // Hybrid app: HTTP para la UI + consumidor Kafka para la saga.
  app.connectMicroservice<MicroserviceOptions>({
    transport: Transport.KAFKA,
    options: {
      client: {
        clientId: process.env.KAFKA_CLIENT_ID ?? 'activation-api',
        brokers,
      },
      consumer: {
        groupId: process.env.KAFKA_GROUP_ID ?? 'activation-api-consumer',
      },
      // Arranca desde el principio para no perder nada. fromBeginning es
      // opción de subscribe() en kafkajs (no del objeto consumer).
      subscribe: { fromBeginning: true },
    },
  });

  app.enableCors({ origin: '*' });

  await app.startAllMicroservices();
  await app.listen(port);

  console.log(`activation-api escuchando en http://localhost:${port}`);
}

void bootstrap();
