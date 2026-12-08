import {
  Controller,
  Get,
  Post,
  Body,
  Param,
  HttpCode,
  HttpStatus,
  BadRequestException,
  Logger,
} from '@nestjs/common';
import { Ctx, EventPattern, Payload, KafkaContext } from '@nestjs/microservices';
import { ClientKafka } from '@nestjs/microservices';
import { Inject } from '@nestjs/common';
import { firstValueFrom } from 'rxjs';

import { Topics, type DomainEvent } from '@tp8/contracts';
import { consumeWithResilience } from '@tp8/kafka-toolkit';

import { createActivationSchema } from '../schemas/createActivationSchema.js';
import { createActivationDto } from './activation_dto.js';
import { Activation } from './activation_interface.js';
import { ActivationsService } from './activations.service.js';

/** Respuesta de RF-02: 202 Accepted con el id y el estado inicial. */
interface CreateActivationResponse {
  activationId: string;
  status: Activation['status'];
}

@Controller('activations')
export class ActivationsController {
  private readonly logger = new Logger(ActivationsController.name);

  constructor(
    private readonly activationsService: ActivationsService,
    @Inject('ACTIVATION_KAFKA')
    private readonly kafkaClient: ClientKafka,
  ) {}

  /**
   * RF-01 / RF-02: crea una activación y responde 202 Accepted de inmediato.
   * El trabajo pesado lo hacen billing y provisioning reaccionando a Kafka.
   */
  @Post()
  @HttpCode(HttpStatus.ACCEPTED)
  async create(@Body() body: unknown): Promise<CreateActivationResponse> {
    const parsed = createActivationSchema.safeParse(body);

    if (!parsed.success) {
      throw new BadRequestException({
        message: 'Solicitud inválida',
        errors: parsed.error.issues,
      });
    }

    const dto = parsed.data as createActivationDto;
    return this.activationsService.create(dto);
  }

  /** RF-09: estado actual y historial de eventos. */
  @Get(':id')
  findOne(@Param('id') id: string) {
    return this.activationsService.findOne(id);
  }

  // -------------------------------------------------------------------------
  // Consumidores: billing y provisioning devuelven su resultado por Kafka.
  // -------------------------------------------------------------------------

  @EventPattern<string>(Topics.BILLING_EVENTS)
  async handleBillingEvent(
    @Payload() message: DomainEvent,
    @Ctx() context: KafkaContext,
  ): Promise<void> {
    await this.consume(Topics.BILLING_EVENTS, message, context, () =>
      this.activationsService.handleBillingEvent(message),
    );
  }

  @EventPattern<string>(Topics.PROVISIONING_EVENTS)
  async handleProvisioningEvent(
    @Payload() message: DomainEvent,
    @Ctx() context: KafkaContext,
  ): Promise<void> {
    await this.consume(Topics.PROVISIONING_EVENTS, message, context, () =>
      this.activationsService.handleProvisioningEvent(message),
    );
  }

  /**
   * Camino estándar de un consumidor: idempotencia + reintentos + DLQ.
   * Si el mensaje falla 3 veces va a <topic>.dlq y no bloquea la partición.
   */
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
      originalHeaders: headersToStrings(raw.headers),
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

/** Los headers de kafkajs pueden traer Buffers, arrays o undefined. */
function headersToStrings(
  headers: Record<string, string | Buffer | Array<string | Buffer> | undefined> | undefined,
): Record<string, string> {
  const result: Record<string, string> = {};

  for (const [key, value] of Object.entries(headers ?? {})) {
    if (value === undefined) continue;

    result[key] = Array.isArray(value)
      ? value
          .map((item) => (Buffer.isBuffer(item) ? item.toString('utf8') : String(item)))
          .join(',')
      : Buffer.isBuffer(value)
        ? value.toString('utf8')
        : String(value);
  }

  return result;
}
