import { NestFactory } from '@nestjs/core';
import { MicroserviceOptions, Transport } from '@nestjs/microservices';
import { AppModule } from './app.module.js';

const brokers = (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(',');
const port = Number(process.env.PORT ?? 3010);

async function bootstrap(): Promise<void> {
  // Hybrid app: HTTP para consultar el historial (GET /events, RF-10) +
  // consumidor de los 4 topics.
  const app = await NestFactory.create(AppModule);

  app.connectMicroservice<MicroserviceOptions>({
    transport: Transport.KAFKA,
    options: {
      client: {
        clientId: process.env.KAFKA_CLIENT_ID ?? 'crm-analytics-service',
        brokers,
      },
      consumer: {
        groupId: process.env.KAFKA_GROUP_ID ?? 'crm-analytics-svc',
      },
      // RF-10: fromBeginning es opción de subscribe() en kafkajs (no del
      // objeto consumer); un group sin offsets lee desde el inicio.
      subscribe: { fromBeginning: true },
    },
  });

  await app.startAllMicroservices();
  await app.listen(port);

  console.log(
    `crm-analytics: 4 topics consumidos + http://localhost:${port}/events`,
  );
}

void bootstrap();
