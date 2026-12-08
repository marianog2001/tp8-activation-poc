import { NestFactory } from '@nestjs/core';
import { MicroserviceOptions, Transport } from '@nestjs/microservices';
import { AppModule } from './app.module.js';

const brokers = (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(',');

async function bootstrap(): Promise<void> {
  const app = await NestFactory.createMicroservice<MicroserviceOptions>(
    AppModule,
    {
      transport: Transport.KAFKA,
      options: {
        client: {
          clientId: process.env.KAFKA_CLIENT_ID ?? 'notification-service',
          brokers,
        },
        consumer: {
          groupId: process.env.KAFKA_GROUP_ID ?? 'notification-svc',
        },
        // fromBeginning es opción de subscribe() en kafkajs (no del objeto
        // consumer): un group sin offsets arranca desde el inicio del topic.
        subscribe: { fromBeginning: true },
      },
    },
  );

  await app.listen();
  console.log('notification-service escuchando eventos de Kafka');
}

void bootstrap();
