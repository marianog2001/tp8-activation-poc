import { NestFactory } from '@nestjs/core';
import { AppModule, /* ObserveInstrument */ } from './app.module.js';
import { MicroserviceOptions, Transport } from '@nestjs/microservices';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);

  app.connectMicroservice<MicroserviceOptions>({
    transport: Transport.KAFKA,
    options: {
      client: {
        clientId: 'activation-api-server',
        brokers: ['localhost:9092'],
      },
      consumer: {
        groupId: 'activation-api-consumer-server',
      },
    },
  });

  await app.startAllMicroservices();

  //  instrument: ObserveInstrument,
  app.enableCors();
  await app.listen(process.env.PORT ?? 3000);
}
await bootstrap();
