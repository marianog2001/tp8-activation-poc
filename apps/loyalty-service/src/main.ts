import { NestFactory } from '@nestjs/core';
import { MicroserviceOptions, Transport } from '@nestjs/microservices';
import { AppModule } from './app.module.js';

const brokers = (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(',');
const port = Number(process.env.PORT ?? 3011);

async function bootstrap(): Promise<void> {
  // Hybrid app: HTTP para inspeccionar el replay (GET /rewards) +
  // consumidor Kafka con group propio.
  const app = await NestFactory.create(AppModule);

  app.connectMicroservice<MicroserviceOptions>({
    transport: Transport.KAFKA,
    options: {
      client: {
        clientId: process.env.KAFKA_CLIENT_ID ?? 'loyalty-service',
        brokers,
      },
      consumer: {
        groupId: process.env.KAFKA_GROUP_ID ?? 'loyalty-svc',
      },
      // Escenario 5 (replay del log): fromBeginning es opción de
      // subscribe() en kafkajs (no del objeto consumer). Un group NUEVO sin
      // offsets arranca desde el principio del topic y procesa todo el
      // historial sin tocar a los demás consumidores.
      subscribe: { fromBeginning: true },
    },
  });

  await app.startAllMicroservices();
  await app.listen(port);

  console.log(
    `loyalty-service: replay de los 4 topics + http://localhost:${port}/rewards`,
  );
}

void bootstrap();
