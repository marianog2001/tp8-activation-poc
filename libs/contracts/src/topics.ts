/**
 * Nombres de topics de la POC.
 *
 * Convención: dominio.tipo. Las DLQ se derivan con `dlqTopic()`.
 * Todos los topics se crean con 3 particiones, retención de 7 días
 * y `customerId` como clave (ver docker/create-topics.sh).
 */
export const Topics = {
  /** activation-api -> billing, provisioning, crm-analytics */
  ACTIVATION_REQUESTED: 'activation.requested',
  /** billing -> activation-api, crm-analytics */
  BILLING_EVENTS: 'billing.events',
  /** provisioning -> activation-api, crm-analytics */
  PROVISIONING_EVENTS: 'provisioning.events',
  /** activation-api -> notification, billing, crm-analytics */
  ACTIVATION_EVENTS: 'activation.events',
} as const;

export type TopicName = (typeof Topics)[keyof typeof Topics];

/**
 * Topic de mensajes muertos de un topic dado.
 * Un mensaje que falla 3 veces se publica acá y no bloquea la partición.
 */
export function dlqTopic(topic: TopicName | string): string {
  return `${topic}.dlq`;
}

/**
 * Nombres de consumer group. Cada servicio usa el suyo para que
 * el rebalanceo de particiones sea independiente entre servicios.
 */
export const ConsumerGroups = {
  ACTIVATION_API: 'activation-api-consumer',
  BILLING: 'billing-svc',
  PROVISIONING: 'provisioning-svc',
  NOTIFICATION: 'notification-svc',
  CRM_ANALYTICS: 'crm-analytics-svc',
} as const;

export type ConsumerGroupName = (typeof ConsumerGroups)[keyof typeof ConsumerGroups];
