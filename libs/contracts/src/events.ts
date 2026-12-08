import { randomUUID } from 'node:crypto';

/**
 * Sobre común de todos los eventos del dominio.
 *
 * El payload cambia según `eventType`; el sobre no. Esto permite
 * evolucionar el contrato sin romper a los consumidores.
 */
export interface EventEnvelope<TPayload = Record<string, unknown>> {
  /** Identificador único del evento. Base de la idempotencia. */
  eventId: string;
  /** Nombre del evento en pasado: describe un hecho ya ocurrido. */
  eventType: EventType;
  /** Versión del contrato. Cambios incompatibles suben la versión. */
  version: number;
  /** Momento en que el hecho ocurrió (ISO 8601, UTC). */
  occurredAt: string;
  /** correlationId = activationId. Agrupa todos los eventos de una activación. */
  correlationId: string;
  /** Cliente dueño del evento. También es la clave del mensaje en Kafka. */
  customerId: string;
  /** Servicio que publicó el evento. */
  source: ServiceName;
  /** Datos propios del evento. */
  payload: TPayload;
}

/** Servicios de la POC. */
export type ServiceName =
  | 'activation-api'
  | 'billing-service'
  | 'provisioning-service'
  | 'notification-service'
  | 'crm-analytics-service'
  | 'loyalty-service';

/**
 * Tipos de evento del dominio.
 *
 * Convención: pasado, porque describen un hecho concreto y ya consumado.
 */
export type EventType =
  | 'ActivationRequested'
  | 'BillingAccountCreated'
  | 'BillingFailed'
  | 'BillingAccountCancelled'
  | 'ProvisioningCompleted'
  | 'ProvisioningFailed'
  | 'ActivationCompleted'
  | 'ActivationFailed';

/** Versión actual de cada contrato. Subir el número rompe consumidores viejos. */
export const EVENT_VERSIONS: Record<EventType, number> = {
  ActivationRequested: 1,
  BillingAccountCreated: 1,
  BillingFailed: 1,
  BillingAccountCancelled: 1,
  ProvisioningCompleted: 1,
  ProvisioningFailed: 1,
  ActivationCompleted: 1,
  ActivationFailed: 1,
};

/** Payload de ActivationRequested. */
export interface ActivationRequestedPayload {
  planId: string;
  /** Canal por el que se contrató. Solo informativo en la POC. */
  channel: string;
  /**
   * Solo para la demo: indica a billing o provisioning que deben fallar.
   * No es un error técnico, por eso no va a la DLQ.
   */
  simulateFailure: 'none' | 'billing' | 'provisioning';
}

/** Payload de BillingAccountCreated. */
export interface BillingAccountCreatedPayload {
  billingAccountId: string;
  planId: string;
}

/** Payload de BillingFailed. */
export interface BillingFailedPayload {
  reason: string;
  planId: string;
}

/** Payload de BillingAccountCancelled (compensación). */
export interface BillingAccountCancelledPayload {
  billingAccountId: string;
  reason: string;
}

/** Payload de ProvisioningCompleted. */
export interface ProvisioningCompletedPayload {
  orderId: string;
  planId: string;
}

/** Payload de ProvisioningFailed. */
export interface ProvisioningFailedPayload {
  reason: string;
  planId: string;
}

/** Payload de ActivationCompleted. */
export interface ActivationCompletedPayload {
  planId: string;
}

/** Payload de ActivationFailed. */
export interface ActivationFailedPayload {
  /** Servicio que provocó el fallo, para diagnosticar rápido. */
  failedStep: 'billing' | 'provisioning';
  reason: string;
}

/** Mapa eventType -> payload. De acá sale el tipado fuerte de los eventos. */
export interface EventPayloadMap {
  ActivationRequested: ActivationRequestedPayload;
  BillingAccountCreated: BillingAccountCreatedPayload;
  BillingFailed: BillingFailedPayload;
  BillingAccountCancelled: BillingAccountCancelledPayload;
  ProvisioningCompleted: ProvisioningCompletedPayload;
  ProvisioningFailed: ProvisioningFailedPayload;
  ActivationCompleted: ActivationCompletedPayload;
  ActivationFailed: ActivationFailedPayload;
}

/** Evento tipado según su `eventType`. */
export type DomainEvent<T extends EventType = EventType> = EventEnvelope<
  EventPayloadMap[T]
> & { eventType: T };

/** Datos de entrada para armar un evento. */
export interface CreateEventInput<T extends EventType> {
  eventType: T;
  correlationId: string;
  customerId: string;
  source: ServiceName;
  payload: EventPayloadMap[T];
}

/**
 * Crea un evento con el sobre completo: `eventId`, `version` y `occurredAt`
 * se generan acá para que ningún servicio los olvide.
 */
export function createEvent<T extends EventType>(
  input: CreateEventInput<T>,
): DomainEvent<T> {
  return {
    eventId: randomUUID(),
    eventType: input.eventType,
    version: EVENT_VERSIONS[input.eventType],
    occurredAt: new Date().toISOString(),
    correlationId: input.correlationId,
    customerId: input.customerId,
    source: input.source,
    payload: input.payload,
  };
}

/**
 * Clave de partición de Kafka.
 *
 * RNF-02: los eventos de un mismo cliente se procesan en orden, así que
 * la clave es `customerId`, no el activationId.
 */
export function partitionKey(event: Pick<EventEnvelope, 'customerId'>): string {
  return event.customerId;
}
