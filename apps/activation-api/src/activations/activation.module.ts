import { Module } from '@nestjs/common';
import { ClientsModule, Transport } from '@nestjs/microservices';

import { ActivationsController } from './activations.controller.js';
import { ActivationsService } from './activations.service.js';
import { ActivationsGateway } from './activations.gateway.js';
import { HealthController } from '../health.controller.js';

const brokers = (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(',');

@Module({
  imports: [
    ClientsModule.register([
      {
        name: 'ACTIVATION_KAFKA',
        transport: Transport.KAFKA,
        options: {
          client: {
            clientId: process.env.KAFKA_CLIENT_ID ?? 'activation-api',
            brokers,
          },
          // Solo se emite desde este cliente (el consumidor lo levanta
          // main.ts vía connectMicroservice); no se necesita consumer acá.
          producerOnlyMode: true,
        },
      },
    ]),
  ],
  controllers: [ActivationsController, HealthController],
  providers: [ActivationsService, ActivationsGateway],
  exports: [ActivationsGateway],
})
export class ActivationsModule {}
