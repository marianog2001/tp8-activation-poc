import { Module } from '@nestjs/common';
import { AppController } from './app.controller.js';
import { AppService } from './app.service.js';
import { BillingsService } from './billings/billings.service.js';
import { BillingsController } from './billings/billings.controller.js';
import { ClientsModule, Transport } from '@nestjs/microservices';

@Module({
  imports: [ClientsModule.register([
  {
    name: 'BILLING_KAFKA',
    transport: Transport.KAFKA,
    options: {
      client: {
        clientId: 'billing-producer',
        brokers: ['localhost:9092'],
      },
    },
  },
]),],
  controllers: [AppController, BillingsController],
  providers: [AppService, BillingsService],
})
export class AppModule {}