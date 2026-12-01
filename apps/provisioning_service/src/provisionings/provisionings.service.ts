import { Injectable, Inject } from '@nestjs/common';
import { ClientKafka } from '@nestjs/microservices';
import { firstValueFrom } from 'rxjs';
import { randomUUID } from 'node:crypto';

@Injectable()
export class ProvisioningsService {
  constructor(
    @Inject('PROVISIONING_KAFKA')
    private readonly kafkaClient: ClientKafka,
  ) {}

  async handleActivationRequested(message: any) {
    console.log('Received activation request:', message);

    const failed = message.failMode === 'provisioning';

    const event = {
      eventId: randomUUID(),
      eventType: failed
        ? 'ProvisioningFailed'
        : 'ProvisioningSucceeded',
      activationId: message.activationId,
      customerId: message.customerId,
      planId: message.planId,
      occurredAt: new Date().toISOString(),
      correlationId: message.correlationId,
    };

    await firstValueFrom(
      this.kafkaClient.emit('provisioning.events', event),
    );

    console.log('Sent provisioning event:', event);
  }

  async handleActivationFailed(message: any) {
    console.log(
      'Activation failed. Provisioning compensation required:',
      message.activationId,
    );

  }
}