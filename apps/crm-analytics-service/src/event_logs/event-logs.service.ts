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
  EventLog,
  createEventLogModel,
} from './event-log.interface.js';

/**
 * crm-analytics es un consumidor pasivo: escucha TODOS los topics y no
 * publica nada. Demuestra que se puede sumar un consumidor sin tocar a los
 * demás (fan-out) y que el historial se puede reprocesar desde el inicio.
 */
@Injectable()
export class EventLogsService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(EventLogsService.name);

  private connection!: mongoose.Connection;
  private eventLogModel!: ReturnType<typeof createEventLogModel>;
  private guard!: IdempotencyGuard;

  async onModuleInit(): Promise<void> {
    this.connection = await connectMongo({
      uri: process.env.MONGO_URI ?? 'mongodb://localhost:27017/?replicaSet=rs0',
      dbName: 'crm_analytics_db',
      logger: this.logger,
    });

    this.eventLogModel = createEventLogModel(this.connection);

    const processedEvents = createProcessedEventsModel(this.connection);
    await processedEvents.init();
    await processedEvents.createIndexes();

    this.guard = new IdempotencyGuard(
      processedEvents,
      this.connection,
      this.logger,
    );

    this.logger.log('crm-analytics inicializado (Mongo)');
  }

  async onModuleDestroy(): Promise<void> {
    await this.connection?.close();
  }

  /** RF-10: registra cada evento recibido, sin duplicar. */
  async record(event: DomainEvent, topic: string): Promise<void> {
    const outcome = await this.guard.process(event.eventId, {
      transactional: async (session) => {
        const doc: EventLog = {
          eventId: event.eventId,
          eventType: event.eventType,
          version: event.version,
          correlationId: event.correlationId,
          customerId: event.customerId,
          source: event.source,
          topic,
          occurredAt: event.occurredAt,
          receivedAt: new Date().toISOString(),
          payload: event.payload as unknown as Record<string, unknown>,
        };

        await this.eventLogModel.create([doc], { session });

        return doc;
      },
    });

    if (outcome === 'duplicate') {
      this.logger.log(`Evento ${event.eventId} ya registrado, descartado`);
      return;
    }

    this.logger.log(
      `Registrado ${event.eventType} (${event.correlationId}) de ${event.source}`,
    );
  }

  /** RF-10: historial de una activación desde el inicio. */
  async historyByCorrelation(correlationId: string): Promise<EventLog[]> {
    return this.eventLogModel
      .find({ correlationId })
      .sort({ occurredAt: 1 })
      .lean();
  }

  /** RF-10: todos los eventos registrados (para reprocesar). */
  async findAll(): Promise<EventLog[]> {
    return this.eventLogModel.find().sort({ receivedAt: 1 }).lean();
  }
}
