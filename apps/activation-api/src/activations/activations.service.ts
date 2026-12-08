import {
  Injectable,
  Inject,
  NotFoundException,
  Logger,
  OnModuleInit,
  OnModuleDestroy,
} from '@nestjs/common';
import { randomUUID } from 'node:crypto';
import { ClientKafka } from '@nestjs/microservices';
import { firstValueFrom } from 'rxjs';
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

import { Activation, FailMode } from './activation_interface.js';
import { createActivationDto } from './activation_dto.js';
import { createActivationsModel } from './activation.schema.js';
import { ActivationsGateway } from './activations.gateway.js';

/**
 * activation-api es el único punto de entrada: expone REST + WebSocket y
 * actúa de agregador de la saga. No llama a ningún servicio; solo junta
 * los resultados que llegan por Kafka.
 *
 * Persistencia en MongoDB (una base por servicio) y publicación vía outbox
 * transaccional: el estado y el evento se guardan en la misma transacción,
 * así no se pierde ninguno si el proceso se cae antes de publicar.
 */
@Injectable()
export class ActivationsService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(ActivationsService.name);

  private connection!: mongoose.Connection;
  private activationsModel!: ReturnType<typeof createActivationsModel>;
  private guard!: IdempotencyGuard;
  private outbox!: OutboxRelay;

  constructor(
    @Inject('ACTIVATION_KAFKA')
    private readonly kafkaClient: ClientKafka,
    private readonly gateway: ActivationsGateway,
  ) {}

  async onModuleInit(): Promise<void> {
    this.connection = await connectMongo({
      uri: process.env.MONGO_URI ?? 'mongodb://localhost:27017/?replicaSet=rs0',
      dbName: 'activation_db',
      logger: this.logger,
    });

    this.activationsModel = createActivationsModel(this.connection);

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

    this.logger.log('activation-api inicializado (Mongo + outbox relay)');
  }

  async onModuleDestroy(): Promise<void> {
    this.outbox?.stop();
    await this.connection?.close();
  }

  /**
   * RF-02: responde 202 Accepted con el activationId y estado PENDING,
   * sin esperar a los demás servicios.
   *
   * La activación y el evento ActivationRequested se guardan en la MISMA
   * transacción de Mongo; el relé del outbox los publica a los 500 ms.
   */
  async create(dto: createActivationDto): Promise<{
    activationId: string;
    status: Activation['status'];
  }> {
    const now = new Date().toISOString();
    const activationId = randomUUID();

    const activation: Activation = {
      _id: activationId,
      customerId: dto.customerId,
      planId: dto.planId,
      simulateFailure: dto.simulateFailure,
      status: 'PENDING',
      steps: {
        billing: { status: 'PENDING' },
        provisioning: { status: 'PENDING' },
      },
      history: [{ eventType: 'ActivationRequested', at: now }],
      createdAt: now,
      updatedAt: now,
    };

    // RF-03: ActivationRequested publicado vía outbox.
    const event = createEvent({
      eventType: 'ActivationRequested',
      correlationId: activationId,
      customerId: dto.customerId,
      source: 'activation-api',
      payload: {
        planId: dto.planId,
        channel: 'web',
        simulateFailure: dto.simulateFailure,
      },
    });

    const session = await this.connection.startSession();

    try {
      await session.withTransaction(async () => {
        await this.activationsModel.create([activation], { session });
        await this.outbox.enqueue(
          {
            topic: Topics.ACTIVATION_REQUESTED,
            key: partitionKey(event),
            value: event as unknown as Record<string, unknown>,
          },
          session,
        );
      });
    } finally {
      session.endSession();
    }

    this.logger.log(`Activación ${activationId} creada (PENDING)`);

    this.gateway.emitActivationChanged(activation);
    this.gateway.emitTimelineEvent(activationId, 'ActivationRequested', {
      customerId: dto.customerId,
      planId: dto.planId,
      simulateFailure: dto.simulateFailure,
    });

    return { activationId, status: activation.status };
  }

  /** RF-09: estado actual + historial de eventos. */
  async findOne(id: string): Promise<Activation> {
    const activation = await this.activationsModel.findById(id).lean();

    if (!activation) {
      throw new NotFoundException(`Activación ${id} no encontrada`);
    }

    return activation as unknown as Activation;
  }

  // -------------------------------------------------------------------------
  // Agregación de la saga: billing y provisioning publican su resultado y
  // activation-api junta ambos para decidir ACTIVE o FAILED.
  // -------------------------------------------------------------------------

  async handleBillingEvent(event: DomainEvent): Promise<void> {
    switch (event.eventType) {
      case 'BillingAccountCreated':
        await this.applyStep(event, 'billing', 'OK');
        break;
      case 'BillingFailed':
        await this.applyStep(event, 'billing', 'FAILED');
        break;
      case 'BillingAccountCancelled':
        // La compensación no cambia el estado de la saga: ya estaba FAILED.
        this.gateway.emitTimelineEvent(
          event.correlationId,
          'BillingAccountCancelled',
          { source: event.source },
        );
        break;
      default:
        this.logger.warn(`Evento de billing desconocido: ${event.eventType}`);
    }
  }

  async handleProvisioningEvent(event: DomainEvent): Promise<void> {
    switch (event.eventType) {
      case 'ProvisioningCompleted':
        await this.applyStep(event, 'provisioning', 'OK');
        break;
      case 'ProvisioningFailed':
        await this.applyStep(event, 'provisioning', 'FAILED');
        break;
      default:
        this.logger.warn(
          `Evento de provisioning desconocido: ${event.eventType}`,
        );
    }
  }

  /**
   * Regla de agregación: guarda el resultado del servicio en el documento.
   * Con los dos OK publica ActivationCompleted; con el primer fallo publica
   * ActivationFailed e ignora los resultados posteriores (salvo registrarlos
   * en el historial).
   *
   * Todo ocurre en una transacción junto con el registro de idempotencia y
   * la encolación del evento final en el outbox.
   */
  private async applyStep(
    event: DomainEvent,
    step: 'billing' | 'provisioning',
    result: 'OK' | 'FAILED',
  ): Promise<void> {
    const activationId = event.correlationId;

    const outcome = await this.guard.process(event.eventId, {
      transactional: async (session) => {
        const activation = await this.activationsModel
          .findById(activationId)
          .session(session);

        if (!activation) {
          throw new NotFoundException(
            `Activación ${activationId} no encontrada`,
          );
        }

        const now = new Date().toISOString();

        activation.history.push({ eventType: event.eventType, at: now });

        const isFinal =
          activation.status === 'ACTIVE' || activation.status === 'FAILED';

        // Resultados posteriores al final: solo se registran en el historial.
        if (isFinal) {
          activation.updatedAt = now;
          await activation.save({ session });
          return activation.toObject() as unknown as Activation;
        }

        activation.steps[step] = { status: result, at: now };
        activation.updatedAt = now;

        let finalEvent: DomainEvent | undefined;

        if (result === 'FAILED') {
          activation.status = 'FAILED';
          finalEvent = createEvent({
            eventType: 'ActivationFailed',
            correlationId: activationId,
            customerId: activation.customerId,
            source: 'activation-api',
            payload: {
              failedStep: step,
              reason: `${step} reportó un fallo`,
            },
          });
        } else if (
          activation.steps.billing.status === 'OK' &&
          activation.steps.provisioning.status === 'OK'
        ) {
          activation.status = 'ACTIVE';
          finalEvent = createEvent({
            eventType: 'ActivationCompleted',
            correlationId: activationId,
            customerId: activation.customerId,
            source: 'activation-api',
            payload: { planId: activation.planId },
          });
        } else {
          activation.status = 'IN_PROGRESS';
        }

        // El evento final también queda en el historial: es lo que la UI
        // (RF-09) y la timeline muestran como cierre de la saga.
        if (finalEvent) {
          activation.history.push({
            eventType: finalEvent.eventType,
            at: now,
          });
        }

        await activation.save({ session });

        // El evento final sale de la MISMA transacción que el estado.
        if (finalEvent) {
          await this.outbox.enqueue(
            {
              topic: Topics.ACTIVATION_EVENTS,
              key: partitionKey(finalEvent),
              value: finalEvent as unknown as Record<string, unknown>,
            },
            session,
          );
        }

        return activation.toObject() as unknown as Activation;
      },
      afterCommit: async (activation) => {
        this.gateway.emitActivationChanged(activation);
        this.gateway.emitTimelineEvent(activationId, event.eventType, {
          step,
          result,
          status: activation.status,
        });
      },
    });

    if (outcome === 'duplicate') {
      this.logger.log(`Evento ${event.eventId} duplicado, descartado`);
    }
  }
}
