import { Module } from '@nestjs/common';
import { ClientsModule, Transport } from '@nestjs/microservices';

import { AppController } from './app.controller.js';
import { AppService } from './app.service.js';
import { ProvisioningsController } from './provisionings/provisionings.controller.js';
import { ProvisioningsService } from './provisionings/provisionings.service.js';

const brokers = (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(',');

@Module({
  imports: [
    ClientsModule.register([
      {
        name: 'PROVISIONING_KAFKA',
        transport: Transport.KAFKA,
        options: {
          client: {
            clientId: process.env.KAFKA_CLIENT_ID ?? 'provisioning-producer',
            brokers,
          },
          // Solo emite; el consumidor lo levanta main.ts (connectMicroservice).
          producerOnlyMode: true,
        },
      },
    ]),
  ],
  controllers: [AppController, ProvisioningsController],
  providers: [AppService, ProvisioningsService],
})
export class AppModule {}
