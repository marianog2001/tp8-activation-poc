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
  BillingAccount,
  createBillingAccountsModel,
} from './billing-account.interface.js';
import {
  PendingCancellation,
  createPendingCancellationsModel,
} from './pending-cancellation.interface.js';

/**
 * billing consume ActivationRequested y crea la cuenta de facturación
 * simulada. Consume también ActivationFailed para anularla (compensación).
 *
 * Publica por outbox para no perder el resultado si el proceso se cae
 * entre el guardado en Mongo y el emit a Kafka.
 */
@Injectable()
export class BillingsService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(BillingsService.name);

  private connection!: mongoose.Connection;
  private accountsModel!: ReturnType<typeof createBillingAccountsModel>;
  private cancellationsModel!: ReturnType<typeof createPendingCancellationsModel>;
  private guard!: IdempotencyGuard;
  private outbox!: OutboxRelay;

  constructor(
    @Inject('BILLING_KAFKA')
    private readonly kafkaClient: ClientKafka,
  ) {}

  async onModuleInit(): Promise<void> {
    this.connection = await connectMongo({
      uri: process.env.MONGO_URI ?? 'mongodb://localhost:27017/?replicaSet=rs0',
      dbName: 'billing_db',
      logger: this.logger,
    });

    this.accountsModel = createBillingAccountsModel(this.connection);
    this.cancellationsModel = createPendingCancellationsModel(this.connection);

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

    this.logger.log('billing inicializado (Mongo + outbox relay)');
  }

  async onModuleDestroy(): Promise<void> {
    this.outbox?.stop();
    await this.connection?.close();
  }

  /** RF-04: crea la cuenta de facturación y publica su resultado. */
  async handleActivationRequested(
    event: DomainEvent<'ActivationRequested'>,
  ): Promise<void> {
    const { correlationId, customerId, payload } = event;
    const shouldFail = payload.simulateFailure === 'billing';

    const outcome = await this.guard.process(event.eventId, {
      transactional: async (session) => {
        if (shouldFail) {
          // Error de negocio simulado: se publica como BillingFailed,
          // NO va a la DLQ (no es un error técnico).
          await this.outbox.enqueue(
            this.message(
              Topics.BILLING_EVENTS,
              createEvent({
                eventType: 'BillingFailed',
                correlationId,
                customerId,
                source: 'billing-service',
                payload: {
                  reason: 'Fallo de facturación simulado para la demo',
                  planId: payload.planId,
                },
              }),
            ),
            session,
          );

          // Si ya había llegado ActivationFailed, limpiamos el marcador.
          await this.cancellationsModel.deleteOne(
            { activationId: correlationId },
            { session },
          );

          return { created: false as const };
        }

        const now = new Date().toISOString();
        const account: BillingAccount = {
          _id: randomUUID(),
          billingAccountId: randomUUID(),
          activationId: correlationId,
          customerId,
          planId: payload.planId,
          status: 'CREATED',
          createdAt: now,
          updatedAt: now,
        };

        await this.accountsModel.create([account], { session });

        // Caso borde: ActivationFailed llegó ANTES de que existiera la
        // cuenta. La creamos y la anulamos en la misma transacción.
        const pending = await this.cancellationsModel
          .findOne({ activationId: correlationId })
          .session(session);

        if (pending) {
          account.status = 'CANCELLED';
          account.updatedAt = new Date().toISOString();

          await this.accountsModel.updateOne(
            { _id: account._id },
            { $set: { status: 'CANCELLED', updatedAt: account.updatedAt } },
            { session },
          );

          await this.cancellationsModel.deleteOne(
            { activationId: correlationId },
            { session },
          );

          await this.outbox.enqueue(
            this.message(
              Topics.BILLING_EVENTS,
              createEvent({
                eventType: 'BillingAccountCancelled',
                correlationId,
                customerId,
                source: 'billing-service',
                payload: {
                  billingAccountId: account.billingAccountId,
                  reason: pending.reason,
                },
              }),
            ),
            session,
          );

          return { created: true as const, cancelled: true as const };
        }

        await this.outbox.enqueue(
          this.message(
            Topics.BILLING_EVENTS,
            createEvent({
              eventType: 'BillingAccountCreated',
              correlationId,
              customerId,
              source: 'billing-service',
              payload: {
                billingAccountId: account.billingAccountId,
                planId: payload.planId,
              },
            }),
          ),
          session,
        );

        return { created: true as const, cancelled: false as const };
      },
    });

    this.logger.log(
      `ActivationRequested ${correlationId}: ${outcome === 'duplicate' ? 'duplicado, descartado' : shouldFail ? 'BillingFailed' : 'cuenta creada'}`,
    );
  }

  /**
   * RF-06: compensación. Si la cuenta existe se anula y se publica
   * BillingAccountCancelled. Si todavía no existe, se deja un marcador
   * para anularla en cuanto se cree (caso borde del documento).
   */
  async handleActivationFailed(
    event: DomainEvent<'ActivationFailed'>,
  ): Promise<void> {
    const { correlationId, customerId } = event;
    const reason = `Activación fallida: ${event.payload.reason}`;

    const outcome = await this.guard.process(event.eventId, {
      transactional: async (session) => {
        const account = await this.accountsModel
          .findOne({ activationId: correlationId })
          .session(session);

        if (!account) {
          // Si el fallo lo provocó billing, esta cuenta nunca va a existir
          // (billing ya publicó BillingFailed en vez de crearla): no tiene
          // sentido dejar un marcador de compensación que nunca se usará.
          if (event.payload.failedStep === 'billing') {
            return 'never-will-exist' as const;
          }

          // El fallo fue de provisioning: la cuenta de billing puede llegar
          // después (carrera documentada), así que se marca para anularla
          // en cuanto se cree.
          await this.cancellationsModel.updateOne(
            { activationId: correlationId },
            {
              $set: {
                correlationId,
                reason,
                at: new Date().toISOString(),
              },
            },
            { upsert: true, session },
          );

          return 'marked' as const;
        }

        if (account.status === 'CANCELLED') {
          return 'already-cancelled' as const;
        }

        const now = new Date().toISOString();

        await this.accountsModel.updateOne(
          { _id: account._id },
          { $set: { status: 'CANCELLED', updatedAt: now } },
          { session },
        );

        await this.outbox.enqueue(
          this.message(
            Topics.BILLING_EVENTS,
            createEvent({
              eventType: 'BillingAccountCancelled',
              correlationId,
              customerId,
              source: 'billing-service',
              payload: {
                billingAccountId: account.billingAccountId,
                reason,
              },
            }),
          ),
          session,
        );

        return 'cancelled' as const;
      },
    });

    this.logger.log(
      `ActivationFailed ${correlationId}: ${outcome === 'duplicate' ? 'duplicado, descartado' : outcome}`,
    );
  }

  /** Envuelve un evento en el formato {key, value} que espera ClientKafka. */
  private message(
    topic: string,
    event: DomainEvent,
  ): { topic: string; key: string; value: Record<string, unknown> } {
    return {
      topic,
      key: partitionKey(event),
      value: event as unknown as Record<string, unknown>,
    };
  }
}
