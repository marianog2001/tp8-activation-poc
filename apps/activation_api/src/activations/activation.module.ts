import { Module } from '@nestjs/common';
import { ClientsModule, Transport } from '@nestjs/microservices';

import { ActivationsController } from './activations.controller.js';
import { ActivationsService } from './activations.service.js';

@Module({
  imports: [
    ClientsModule.register([
      {
        name: 'ACTIVATION_KAFKA',
        transport: Transport.KAFKA,
        options: {
          client: {
            clientId: 'activation-api',
            brokers: ['localhost:9092'],
          },
          consumer: {
            groupId: 'activation-api-consumer',
          },
        },
      },
    ]),
  ],
  controllers: [ActivationsController],
  providers: [ActivationsService],
})
export class ActivationsModule {}