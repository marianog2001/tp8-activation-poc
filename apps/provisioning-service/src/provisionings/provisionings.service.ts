import {
  Injectable,
  Inject,
  Logger,
  OnModuleInit,
  OnModuleDestroy,
} from '@nestjs/common';
import { ClientKafka } from '@nestjs/microservices';
import { firstValueFrom } from 'rxjs';
import { randomUUID } from 'node:crypto';
import type mongoose from 'mongoose';

import {
  Topics,
  partitionKey,
  createEvent,
  type DomainEvent,
} from '@tp8/contracts';
import {
  connectMongo,
  createOutboxModel,
  createProcessedEventsModel,
  IdempotencyGuard,
  OutboxRelay,
} from '@tp8/kafka-toolkit';

import {
  ProvisioningOrder,
  createProvisioningOrdersModel,
} from './provisioning-order.interface.js';

/** Retardo simulado del aprovisionamiento: entre 1 y 3 segundos. */
const MIN_DELAY_MS = 1_000;
const MAX_DELAY_MS = 3_000;

/**
 * provisioning simula el aprovisionamiento de la línea con un retardo
 * aleatorio de 1 a 3 segundos. Puede fallar a pedido (simulateFailure).
 *
 * No tiene nada que compensar: si la activación falla, simplemente registra
 * que la orden quedó sin completar.
 */
@Injectable()
export class ProvisioningsService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(ProvisioningsService.name);

  private connection!: mongoose.Connection;
  private ordersModel!: ReturnType<typeof createProvisioningOrdersModel>;
  private guard!: IdempotencyGuard;
  private outbox!: OutboxRelay;

  constructor(
    @Inject('PROVISIONING_KAFKA')
    private readonly kafkaClient: ClientKafka,
  ) {}

  async onModuleInit(): Promise<void> {
    this.connection = await connectMongo({
      uri: process.env.MONGO_URI ?? 'mongodb://localhost:27017/?replicaSet=rs0',
      dbName: 'provisioning_db',
      logger: this.logger,
    });

    this.ordersModel = createProvisioningOrdersModel(this.connection);

    const processedEvents = createProcessedEventsModel(this.connection);
    await processedEvents.init();
    await processedEvents.createIndexes();

    this.guard = new IdempotencyGuard(
      processedEvents,
      this.connection,
      this.logger,
    );

    const outboxModel = createOutboxModel(this.connection);
    await outboxModel.init();
    await outboxModel.createIndexes();

    this.outbox = new OutboxRelay({
      model: outboxModel,
      publish: async (topic, message) => {
        await firstValueFrom(this.kafkaClient.emit(topic, message));
      },
      logger: this.logger,
    });
    this.outbox.start();

    this.logger.log('provisioning inicializado (Mongo + outbox relay)');
  }

  async onModuleDestroy(): Promise<void> {
    this.outbox?.stop();
    await this.connection?.close();
  }

  /** RF-04: procesa ActivationRequested en paralelo con billing. */
  async handleActivationRequested(
    event: DomainEvent<'ActivationRequested'>,
  ): Promise<void> {
    const { correlationId, customerId, payload } = event;
    const shouldFail = payload.simulateFailure === 'provisioning';

    const delay = randomDelay(MIN_DELAY_MS, MAX_DELAY_MS);
    this.logger.log(
      `Procesando aprobacionamiento de ${correlationId} (retardo ${delay} ms)`,
    );

    // Simula el trabajo real del aprovisionamiento.
    await sleep(delay);

    const outcome = await this.guard.process(event.eventId, {
      transactional: async (session) => {
        const now = new Date().toISOString();
        const order: ProvisioningOrder = {
          _id: randomUUID(),
          orderId: randomUUID(),
          activationId: correlationId,
          customerId,
          planId: payload.planId,
          status: shouldFail ? 'FAILED' : 'COMPLETED',
          createdAt: now,
          updatedAt: now,
        };

        await this.ordersModel.create([order], { session });

        // Error de negocio simulado: sale como ProvisioningFailed por el
        // topic normal, no va a la DLQ.
        await this.outbox.enqueue(
          {
            topic: Topics.PROVISIONING_EVENTS,
            key: partitionKey(event),
            value: createEvent({
              eventType: shouldFail
                ? 'ProvisioningFailed'
                : 'ProvisioningCompleted',
              correlationId,
              customerId,
              source: 'provisioning-service',
              payload: shouldFail
                ? {
                    reason: 'Fallo de aprovisionamiento simulado para la demo',
                    planId: payload.planId,
                  }
                : { orderId: order.orderId, planId: payload.planId },
            }) as unknown as Record<string, unknown>,
          },
          session,
        );

        return order.status;
      },
    });

    this.logger.log(
      `ActivationRequested ${correlationId}: ${outcome === 'duplicate' ? 'duplicado, descartado' : outcome}`,
    );
  }

  /**
   * provisioning no aprovisiona nada (no hay línea que desaprovisionar),
   * pero deja registro para que se vea en la timeline que reaccionó.
   */
  async handleActivationFailed(
    event: DomainEvent<'ActivationFailed'>,
  ): Promise<void> {
    const outcome = await this.guard.process(event.eventId, {
      transactional: async (session) => {
        await this.ordersModel.updateMany(
          { activationId: event.correlationId, status: 'PENDING' },
          {
            $set: {
              status: 'FAILED',
              updatedAt: new Date().toISOString(),
            },
          },
          { session },
        );

        return true;
      },
    });

    this.logger.log(
      `ActivationFailed ${event.correlationId}: ${outcome === 'duplicate' ? 'duplicado, descartado' : 'orden marcada sin completar'}`,
    );
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function randomDelay(min: number, max: number): number {
  return Math.floor(Math.random() * (max - min + 1)) + min;
}
