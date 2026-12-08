import {
  Injectable,
  Logger,
  OnModuleInit,
  OnModuleDestroy,
} from '@nestjs/common';
import * as nodemailer from 'nodemailer';
import type { Transporter } from 'nodemailer';
import { randomUUID } from 'node:crypto';
import type mongoose from 'mongoose';

import type { DomainEvent } from '@tp8/contracts';
import {
  connectMongo,
  createProcessedEventsModel,
  IdempotencyGuard,
} from '@tp8/kafka-toolkit';

import {
  Notification,
  createNotificationsModel,
} from './notification.interface.js';

/**
 * notification consume activation.events y envía el email de bienvenida
 * o de error a Mailhog. RF-07: un email por cada ActivationCompleted o
 * ActivationFailed, sin duplicados (idempotencia + índice único).
 */
@Injectable()
export class NotificationsService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(NotificationsService.name);

  private connection!: mongoose.Connection;
  private notificationsModel!: ReturnType<typeof createNotificationsModel>;
  private guard!: IdempotencyGuard;
  private transporter!: Transporter;

  async onModuleInit(): Promise<void> {
    this.connection = await connectMongo({
      uri: process.env.MONGO_URI ?? 'mongodb://localhost:27017/?replicaSet=rs0',
      dbName: 'notification_db',
      logger: this.logger,
    });

    this.notificationsModel = createNotificationsModel(this.connection);

    const processedEvents = createProcessedEventsModel(this.connection);
    await processedEvents.init();
    await processedEvents.createIndexes();

    this.guard = new IdempotencyGuard(
      processedEvents,
      this.connection,
      this.logger,
    );

    this.transporter = nodemailer.createTransport({
      host: process.env.MAILHOG_HOST ?? 'localhost',
      port: Number(process.env.MAILHOG_PORT ?? 1025),
      secure: false,
      ignoreTLS: true,
    });

    this.logger.log('notification inicializado (Mongo + Mailhog)');
  }

  async onModuleDestroy(): Promise<void> {
    await this.connection?.close();
  }

  /** RF-07: envía un email por cada evento final de activación. */
  async handleActivationEvent(
    event: DomainEvent<'ActivationCompleted' | 'ActivationFailed'>,
  ): Promise<void> {
    const { correlationId, customerId, eventType, payload } = event;

    const mail =
      eventType === 'ActivationCompleted'
        ? {
            subject: 'Activación completada',
            text: `Tu servicio se ha activado correctamente.

Identificador de activación: ${correlationId}
Plan: ${'planId' in payload ? payload.planId : ''}`,
          }
        : {
            subject: 'Activación fallida',
            text: `No fue posible completar la activación de tu servicio.

Identificador de activación: ${correlationId}
Motivo: ${'reason' in payload ? payload.reason : 'error desconocido'}`,
          };

    const outcome = await this.guard.process(event.eventId, {
      transactional: async (session) => {
        const notification: Notification = {
          _id: randomUUID(),
          activationId: correlationId,
          customerId,
          eventType,
          subject: mail.subject,
          to: 'cliente@ejemplo.com',
          sentAt: new Date().toISOString(),
        };

        // El registro entra en la misma transacción que el idempotencia.
        await this.notificationsModel.create([notification], { session });

        return notification;
      },
      afterCommit: async (notification) => {
        // El email sale después del commit: si falla, el evento ya quedó
        // registrado y no se reintenta en bucle.
        await this.transporter.sendMail({
          from: 'notification-service@tp8.local',
          to: notification.to,
          subject: mail.subject,
          text: mail.text,
        });

        this.logger.log(
          `Email enviado a ${notification.to} por ${eventType} (${correlationId})`,
        );
      },
    });

    if (outcome === 'duplicate') {
      this.logger.log(
        `Evento ${event.eventId} duplicado, email no reenviado`,
      );
    }
  }

  /** Acepta también los eventos que no son finales (los ignora). */
  async handleAnyActivationEvent(event: DomainEvent): Promise<void> {
    if (
      event.eventType !== 'ActivationCompleted' &&
      event.eventType !== 'ActivationFailed'
    ) {
      this.logger.log(`Evento ignorado: ${event.eventType}`);
      return;
    }

    await this.handleActivationEvent(
      event as DomainEvent<'ActivationCompleted' | 'ActivationFailed'>,
    );
  }
}
