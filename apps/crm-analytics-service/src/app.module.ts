import { Module } from '@nestjs/common';
import { ClientsModule, Transport } from '@nestjs/microservices';

import { AppController } from './app.controller.js';
import { AppService } from './app.service.js';
import { EventLogsController } from './event_logs/event-logs.controller.js';
import { EventLogsService } from './event_logs/event-logs.service.js';

const brokers = (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(',');

@Module({
  imports: [
    ClientsModule.register([
      {
        name: 'CRM_KAFKA',
        transport: Transport.KAFKA,
        options: {
          client: {
            clientId: process.env.KAFKA_CLIENT_ID ?? 'crm-analytics-producer',
            brokers,
          },
          // Solo emite; el consumidor lo levanta main.ts (connectMicroservice).
          producerOnlyMode: true,
        },
      },
    ]),
  ],
  controllers: [AppController, EventLogsController],
  providers: [AppService, EventLogsService],
})
export class AppModule {}
