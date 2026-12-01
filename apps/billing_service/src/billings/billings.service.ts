import { Injectable } from '@nestjs/common';
import { Inject } from '@nestjs/common';
import { ClientKafka } from '@nestjs/microservices';
import { firstValueFrom } from 'rxjs';
import { randomUUID } from 'node:crypto';
import { BillingAccount } from './billing-account.interface.js';

@Injectable()
export class BillingsService {
  constructor(
    @Inject('BILLING_KAFKA') private readonly kafkaClient: ClientKafka,
  ) {}

  private accounts = new Map<string, BillingAccount>();

  async handleActivationRequested(message: any) {
    console.log('Procesando solicitud de facturación...');

    const failed = message.failMode === 'billing';

    console.log('Resultado de la facturación:', failed ? 'Fallida' : 'Exitosa');

    const event = {
      eventId: crypto.randomUUID(),
      eventType: failed ? 'BillingFailed' : 'BillingSucceeded',
      activationId: message.activationId,
      customerId: message.customerId,
      planId: message.planId,
      occurredAt: new Date().toISOString(),
      correlationId: message.correlationId,
    };

    const account: BillingAccount = {
      billingAccountId:crypto.randomUUID(),
      activationId: message.activationId,
      customerId: message.customerId,
      planId: message.planId,
      status: 'CREATED',
      createdAt: new Date().toISOString(),
    };

    this.accounts.set(account.activationId, account);

    await firstValueFrom(this.kafkaClient.emit('billing.events', event));

    console.log(`Evento publicado: ${event.eventType}`);
  }

  async handleActivationFailed(message: any) {
    const account = this.accounts.get(message.activationId);

    if (!account) {
      console.log(
        'No existe una cuenta de facturación para esta activación:',
        message.activationId,
      );
      return;
    }

    if (account.status === 'CANCELLED') {
      console.log('La cuenta ya fue cancelada:', account.activationId);
      return;
    }

    account.status = 'CANCELLED';

    const event = {
      eventId: randomUUID(),
      eventType: 'BillingAccountCancelled',
      billingAccountId: account.billingAccountId,
      activationId: account.activationId,
      customerId: account.customerId,
      occurredAt: new Date().toISOString(),
      correlationId: message.correlationId,
    };

    await firstValueFrom(this.kafkaClient.emit('billing.events', event));

    console.log('Cuenta de facturación cancelada:', account);
  }
}
