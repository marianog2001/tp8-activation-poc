import { Module } from '@nestjs/common';
import { ClientsModule, Transport } from '@nestjs/microservices';

import { RewardsController } from './rewards/rewards.controller.js';
import { RewardsService } from './rewards/rewards.service.js';

const brokers = (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(',');

@Module({
  imports: [
    ClientsModule.register([
      {
        name: 'LOYALTY_KAFKA',
        transport: Transport.KAFKA,
        options: {
          client: {
            clientId: process.env.KAFKA_CLIENT_ID ?? 'loyalty-producer',
            brokers,
          },
          // Solo emite (DLQ); el consumidor lo levanta main.ts.
          producerOnlyMode: true,
        },
      },
    ]),
  ],
  controllers: [RewardsController],
  providers: [RewardsService],
})
export class AppModule {}
