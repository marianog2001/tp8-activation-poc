import { Injectable, Inject, NotFoundException } from '@nestjs/common';
import { randomUUID } from 'node:crypto';
import { Activation } from './activation_interface.js';
import { createActivationDto } from './activation_dto.js';
import { ClientKafka } from '@nestjs/microservices';
import { firstValueFrom } from 'rxjs';

@Injectable()
export class ActivationsService {
  private activations = new Map<string, Activation>();
  private finalEventsPublished = new Set<string>();

  constructor(
    @Inject('ACTIVATION_KAFKA')
    private readonly kafkaClient: ClientKafka,
  ) {}

  async create(dto: createActivationDto) {
    const activation: Activation = {
      activationId: randomUUID(),
      customerId: dto.customerId,
      planId: dto.planId,
      failMode: dto.failMode,
      status: 'PENDING',
      billingStatus: 'PENDING',
      provisioningStatus: 'PENDING',
      history: [
        {
          eventType: 'ActivationCreated',
          at: new Date().toISOString(),
        },
      ],
    };
    console.log('Activation API recibió una solicitud:', dto);
    this.activations.set(activation.activationId, activation);

    const event = {
      eventId: randomUUID(),
      eventType: 'ActivationRequested',
      activationId: activation.activationId,
      customerId: activation.customerId,
      planId: activation.planId,
      failMode: activation.failMode,
      occurredAt: new Date().toISOString(),
      correlationId: activation.activationId,
    };

    await firstValueFrom(
      this.kafkaClient.emit('activation.requested', {
        key: activation.activationId,
        value: event,
      }),
    );

    console.log('Activation API envió un evento a Kafka:', event);

    return {
      activationId: activation.activationId,
      status: activation.status,
    };
  }

  findOne(id: string): Activation {
    const activation = this.activations.get(id);

    if (!activation) {
      throw new NotFoundException('Activation not found');
    }

    return activation;
  }

  async handleBillingSucceeded(message: any) {
  const activation = this.findOne(message.activationId);

  if (
    activation.status === 'FAILED' ||
    activation.billingStatus === 'SUCCEEDED'
  ) {
    return;
  }

  activation.billingStatus = 'SUCCEEDED';

  activation.history.push({
    eventType: 'BillingSucceeded',
    at: new Date().toISOString(),
  });

  if (activation.provisioningStatus === 'SUCCEEDED') {
    activation.status = 'ACTIVE';
    await this.publishFinalEvent(activation);
  } else {
    activation.status = 'IN_PROGRESS';
  }
}

  async handleBillingFailed(message: any) {
  const activation = this.findOne(message.activationId);

  if (activation.status === 'FAILED' || activation.status === 'ACTIVE') {
    return;
  }

  activation.billingStatus = 'FAILED';
  activation.status = 'FAILED';

  activation.history.push({
    eventType: 'BillingFailed',
    at: new Date().toISOString(),
  });

  await this.publishFinalEvent(activation);
}

  async handleProvisioningSucceeded(message: any) {
  const activation = this.findOne(message.activationId);

  if (
    activation.status === 'FAILED' ||
    activation.provisioningStatus === 'SUCCEEDED'
  ) {
    return;
  }

  activation.provisioningStatus = 'SUCCEEDED';

  activation.history.push({
    eventType: 'ProvisioningSucceeded',
    at: new Date().toISOString(),
  });

  if (activation.billingStatus === 'SUCCEEDED') {
    activation.status = 'ACTIVE';
    await this.publishFinalEvent(activation);
  } else {
    activation.status = 'IN_PROGRESS';
  }
}

  async handleProvisioningFailed(message: any) {
  const activation = this.findOne(message.activationId);

  if (activation.status === 'FAILED' || activation.status === 'ACTIVE') {
    return;
  }

  activation.provisioningStatus = 'FAILED';
  activation.status = 'FAILED';

  activation.history.push({
    eventType: 'ProvisioningFailed',
    at: new Date().toISOString(),
  });

  await this.publishFinalEvent(activation);
}

  private async publishFinalEvent(activation: Activation) {
  if (this.finalEventsPublished.has(activation.activationId)) {
    return;
  }

  const completed = activation.status === 'ACTIVE';

  const event = {
    eventId: randomUUID(),
    eventType: completed ? 'ActivationCompleted' : 'ActivationFailed',
    activationId: activation.activationId,
    customerId: activation.customerId,
    planId: activation.planId,
    occurredAt: new Date().toISOString(),
    correlationId: activation.activationId,
  };

  this.finalEventsPublished.add(activation.activationId);

  await firstValueFrom(
    this.kafkaClient.emit('activation.events', {
      key: activation.activationId,
      value: event,
    }),
  );

  console.log('Activation API publicó el resultado final:', event);
}
}
