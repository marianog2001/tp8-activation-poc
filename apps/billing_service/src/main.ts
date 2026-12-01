
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module.js';
import { MicroserviceOptions, Transport } from '@nestjs/microservices';

async function bootstrap() {
  const app = await NestFactory.createMicroservice<MicroserviceOptions>(
    AppModule,
    {
      transport: Transport.KAFKA,
      options: {
        client: {
          clientId: 'billing-service',
          brokers: ['localhost:9092'],
        },
        consumer: {
          groupId: 'billing-service-consumer',
        },
        suscribe: {
          fromBeginning: true,  
        },
      },
    },
  );

  await app.listen();
}

bootstrap();
