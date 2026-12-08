import {
  Injectable,
  Logger,
  OnModuleInit,
  OnModuleDestroy,
} from '@nestjs/common';
import type mongoose from 'mongoose';

import type { DomainEvent } from '@tp8/contracts';
import {
  connectMongo,
  createProcessedEventsModel,
  IdempotencyGuard,
} from '@tp8/kafka-toolkit';

import {
  LoyaltyEvent,
  createLoyaltyEventModel,
} from './reward.interface.js';

/**
 * Loyalty: el "nuevo consumidor" del escenario 5. Tiene un consumer group
 * propio (`loyalty-svc`) con `fromBeginning: true`, así que al levantarse
 * repite TODO el historial de los 4 topics sin que los demás consumidores
 * se enteren (replay del log).
 */
@Injectable()
export class RewardsService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(RewardsService.name);

  private connection!: mongoose.Connection;
  private loyaltyModel!: ReturnType<typeof createLoyaltyEventModel>;
  private guard!: IdempotencyGuard;

  async onModuleInit(): Promise<void> {
    this.connection = await connectMongo({
      uri: process.env.MONGO_URI ?? 'mongodb://localhost:27017/?replicaSet=rs0',
      dbName: 'loyalty_db',
      logger: this.logger,
    });

    this.loyaltyModel = createLoyaltyEventModel(this.connection);

    const processedEvents = createProcessedEventsModel(this.connection);
    await processedEvents.init();
    await processedEvents.createIndexes();

    this.guard = new IdempotencyGuard(
      processedEvents,
      this.connection,
      this.logger,
    );

    this.logger.log('loyalty inicializado (Mongo + replay desde el inicio)');
  }

  async onModuleDestroy(): Promise<void> {
    await this.connection?.close();
  }

  /** Registra el evento para acumular puntos; idempotente por eventId. */
  async record(event: DomainEvent, topic: string): Promise<void> {
    const outcome = await this.guard.process(event.eventId, {
      transactional: async (session) => {
        const doc: LoyaltyEvent = {
          eventId: event.eventId,
          eventType: event.eventType,
          correlationId: event.correlationId,
          customerId: event.customerId,
          source: event.source,
          topic,
          occurredAt: event.occurredAt,
          receivedAt: new Date().toISOString(),
        };

        await this.loyaltyModel.create([doc], { session });

        return doc;
      },
    });

    if (outcome === 'duplicate') {
      this.logger.log(`Evento ${event.eventId} ya estaba, descartado`);
      return;
    }

    this.logger.log(
      `Replay: ${event.eventType} (${event.correlationId}) de ${event.source}`,
    );
  }

  /** Todos los eventos vistos por loyalty (para la demo). */
  async findAll(): Promise<LoyaltyEvent[]> {
    return this.loyaltyModel.find().sort({ receivedAt: 1 }).lean();
  }
}
