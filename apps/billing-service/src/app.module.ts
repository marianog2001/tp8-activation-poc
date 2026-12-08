import { Module } from '@nestjs/common';
import { ClientsModule, Transport } from '@nestjs/microservices';

import { AppController } from './app.controller.js';
import { AppService } from './app.service.js';
import { BillingsController } from './billings/billings.controller.js';
import { BillingsService } from './billings/billings.service.js';

const brokers = (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(',');

@Module({
  imports: [
    ClientsModule.register([
      {
        name: 'BILLING_KAFKA',
        transport: Transport.KAFKA,
        options: {
          client: {
            clientId: process.env.KAFKA_CLIENT_ID ?? 'billing-producer',
            brokers,
          },
          // Solo emite; el consumidor lo levanta main.ts (connectMicroservice).
          producerOnlyMode: true,
        },
      },
    ]),
  ],
  controllers: [AppController, BillingsController],
  providers: [AppService, BillingsService],
})
export class AppModule {}
