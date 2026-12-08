import { dlqTopic } from '@tp8/contracts';
import type { ToolkitLogger } from './logger.js';
import { consoleLogger } from './logger.js';
import { withRetries, type RetryOptions } from './retries.js';

/** Publicador genérico: cada servicio lo adapta a su ClientKafka. */
export type PublishFn = (topic: string, message: DlqMessage) => Promise<void>;

export interface DlqMessage {
  /** Mensaje original tal como llegó, para poder reprocesarlo a mano. */
  value: unknown;
  headers: Record<string, string>;
}

export interface ResilienceOptions {
  /** Topic original (la DLQ se deriva con dlqTopic()). */
  topic: string;
  /** Para los logs. */
  eventId?: string;
  /** Lógica de negocio + idempotencia. */
  process: () => Promise<void>;
  /** Publica en la DLQ. Normalmente un adapter sobre ClientKafka. */
  publish: PublishFn;
  /** Mensaje original, para mandarlo a la DLQ. */
  originalValue: unknown;
  /** Headers originales del mensaje (correlationId, etc.). */
  originalHeaders?: Record<string, string>;
  /** Motivo del fallo que se agrega en los headers de la DLQ. */
  reason?: string;
  retry?: Omit<RetryOptions, 'label'>;
  logger?: ToolkitLogger;
}

export type ConsumptionOutcome = 'processed' | 'dead-lettered';

/**
 * Camino de un consumidor ante un error técnico:
 *
 * 1. reintenta 3 veces con espera creciente (1 s, 2 s, 4 s);
 * 2. si sigue fallando, publica el mensaje original en <topic>.dlq con el
 *    motivo en los headers y continúa con el siguiente;
 * 3. nunca propaga el error, así el offset se confirma y la partición
 *    no queda bloqueada (RNF-04).
 *
 * Los errores de negocio simulados (simulateFailure) no pasan por acá:
 * se publican como BillingFailed o ProvisioningFailed.
 */
export async function consumeWithResilience(
  options: ResilienceOptions,
): Promise<ConsumptionOutcome> {
  const {
    topic,
    eventId,
    process,
    publish,
    originalValue,
    originalHeaders = {},
    reason = 'error desconocido',
    retry,
    logger = consoleLogger,
  } = options;

  try {
    await withRetries(process, { ...retry, label: eventId ?? topic });
    return 'processed';
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);

    logger.error(
      `[kafka-toolkit] ${eventId ?? topic}: agotó los reintentos, va a la DLQ`,
      message,
    );

    await publish(dlqTopic(topic), {
      value: originalValue,
      headers: {
        ...originalHeaders,
        'x-original-topic': topic,
        'x-error-message': message.slice(0, 500),
        'x-error-reason': reason,
        'x-failed-at': new Date().toISOString(),
        ...(eventId ? { 'x-event-id': eventId } : {}),
      },
    });

    return 'dead-lettered';
  }
}
