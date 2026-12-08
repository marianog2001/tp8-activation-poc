import { Controller, Inject, Logger } from '@nestjs/common';
import { Ctx, EventPattern, Payload, KafkaContext } from '@nestjs/microservices';
import { ClientKafka } from '@nestjs/microservices';
import { firstValueFrom } from 'rxjs';

import { Topics, type DomainEvent } from '@tp8/contracts';
import { consumeWithResilience } from '@tp8/kafka-toolkit';

import { NotificationsService } from './notifications.service.js';

@Controller()
export class NotificationsController {
  private readonly logger = new Logger(NotificationsController.name);

  constructor(
    private readonly notificationsService: NotificationsService,
    @Inject('NOTIFICATION_KAFKA')
    private readonly kafkaClient: ClientKafka,
  ) {}

  /** RF-07: un email por cada ActivationCompleted o ActivationFailed. */
  @EventPattern<string>(Topics.ACTIVATION_EVENTS)
  async handleActivationEvent(
    @Payload() message: DomainEvent,
    @Ctx() context: KafkaContext,
  ): Promise<void> {
    const raw = context.getMessage();

    await consumeWithResilience({
      topic: Topics.ACTIVATION_EVENTS,
      eventId: message?.eventId,
      originalValue: raw.value,
      originalHeaders: normalizeHeaders(raw.headers),
      publish: async (dlq, msg) => {
        await firstValueFrom(
          this.kafkaClient.emit(dlq, {
            key: message?.customerId ?? message?.eventId,
            value: msg.value,
            headers: msg.headers,
          }),
        );
      },
      process: () =>
        this.notificationsService.handleAnyActivationEvent(message),
      logger: this.logger,
    });
  }
}

function normalizeHeaders(
  headers:
    | Record<string, string | Buffer | Array<string | Buffer> | undefined>
    | undefined,
): Record<string, string> {
  const result: Record<string, string> = {};

  for (const [key, value] of Object.entries(headers ?? {})) {
    if (value === undefined) continue;

    result[key] = Array.isArray(value)
      ? value
          .map((item) =>
            Buffer.isBuffer(item) ? item.toString('utf8') : String(item),
          )
          .join(',')
      : Buffer.isBuffer(value)
        ? value.toString('utf8')
        : String(value);
  }

  return result;
}
