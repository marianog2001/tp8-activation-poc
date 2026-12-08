import { Controller, Inject, Logger } from '@nestjs/common';
import { Ctx, EventPattern, Payload, KafkaContext } from '@nestjs/microservices';
import { ClientKafka } from '@nestjs/microservices';
import { firstValueFrom } from 'rxjs';

import { Topics, type DomainEvent } from '@tp8/contracts';
import { consumeWithResilience } from '@tp8/kafka-toolkit';

import { ProvisioningsService } from './provisionings.service.js';

@Controller()
export class ProvisioningsController {
  private readonly logger = new Logger(ProvisioningsController.name);

  constructor(
    private readonly provisioningsService: ProvisioningsService,
    @Inject('PROVISIONING_KAFKA')
    private readonly kafkaClient: ClientKafka,
  ) {}

  @EventPattern<string>(Topics.ACTIVATION_REQUESTED)
  async handleActivationRequested(
    @Payload() message: DomainEvent,
    @Ctx() context: KafkaContext,
  ): Promise<void> {
    await this.consume(
      Topics.ACTIVATION_REQUESTED,
      message,
      context,
      () =>
        this.provisioningsService.handleActivationRequested(
          message as DomainEvent<'ActivationRequested'>,
        ),
    );
  }

  @EventPattern<string>(Topics.ACTIVATION_EVENTS)
  async handleActivationEvent(
    @Payload() message: DomainEvent,
    @Ctx() context: KafkaContext,
  ): Promise<void> {
    if (message.eventType !== 'ActivationFailed') {
      return;
    }

    await this.consume(
      Topics.ACTIVATION_EVENTS,
      message,
      context,
      () =>
        this.provisioningsService.handleActivationFailed(
          message as DomainEvent<'ActivationFailed'>,
        ),
    );
  }

  /** Reintentos (1 s, 2 s, 4 s) y DLQ para errores técnicos. */
  private async consume(
    topic: string,
    message: DomainEvent,
    context: KafkaContext,
    process: () => Promise<void>,
  ): Promise<void> {
    const raw = context.getMessage();

    await consumeWithResilience({
      topic,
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
      process,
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
