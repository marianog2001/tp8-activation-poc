import { Controller, Get, Inject, Logger } from '@nestjs/common';
import { Ctx, EventPattern, Payload, KafkaContext } from '@nestjs/microservices';
import { ClientKafka } from '@nestjs/microservices';
import { firstValueFrom } from 'rxjs';

import { Topics, type DomainEvent } from '@tp8/contracts';
import { consumeWithResilience } from '@tp8/kafka-toolkit';

import { RewardsService } from './rewards.service.js';

/**
 * Loyalty escucha los cuatro topics con su propio consumer group
 * (escenario 5 de la demo: replay del log).
 */
@Controller('rewards')
export class RewardsController {
  private readonly logger = new Logger(RewardsController.name);

  constructor(
    private readonly rewardsService: RewardsService,
    @Inject('LOYALTY_KAFKA')
    private readonly kafkaClient: ClientKafka,
  ) {}

  @EventPattern<string>(Topics.ACTIVATION_REQUESTED)
  async onActivationRequested(
    @Payload() message: DomainEvent,
    @Ctx() context: KafkaContext,
  ): Promise<void> {
    await this.consume(Topics.ACTIVATION_REQUESTED, message, context);
  }

  @EventPattern<string>(Topics.BILLING_EVENTS)
  async onBillingEvent(
    @Payload() message: DomainEvent,
    @Ctx() context: KafkaContext,
  ): Promise<void> {
    await this.consume(Topics.BILLING_EVENTS, message, context);
  }

  @EventPattern<string>(Topics.PROVISIONING_EVENTS)
  async onProvisioningEvent(
    @Payload() message: DomainEvent,
    @Ctx() context: KafkaContext,
  ): Promise<void> {
    await this.consume(Topics.PROVISIONING_EVENTS, message, context);
  }

  @EventPattern<string>(Topics.ACTIVATION_EVENTS)
  async onActivationEvent(
    @Payload() message: DomainEvent,
    @Ctx() context: KafkaContext,
  ): Promise<void> {
    await this.consume(Topics.ACTIVATION_EVENTS, message, context);
  }

  /** GET /rewards — todos los eventos vistos por loyalty. */
  @Get()
  findAll() {
    return this.rewardsService.findAll();
  }

  private async consume(
    topic: string,
    message: DomainEvent,
    context: KafkaContext,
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
      process: () => this.rewardsService.record(message, topic),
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
