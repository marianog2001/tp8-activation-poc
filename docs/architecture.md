# Arquitectura — POC Activación de Servicios con Kafka

Este documento describe cómo está construida la POC: el flujo de la saga, los
topicos, quién consume qué, y los patrones (outbox, idempotencia, reintentos,
DLQ, fan-out y replay) que sostienen los requisitos no funcionales.

El índice de requisitos (RF/RNF) y el mapeo a evidencia están en el
[`README.md`](../README.md). El guion paso a paso está en
[`demo-script.md`](demo-script.md).

---

## 1. Visión general

Se modela la **activación de un servicio de telecomunicaciones** como una
**saga orquestada solo por eventos**: ningún servicio llama por HTTP a otro.
`activation-api` es el único punto de entrada para la UI y, además, el
**agregador de la saga**: publica el evento inicial, observa los resultados de
los demás servicios y cierra la activación.

```
   UI ──HTTP──▶ activation-api ──▶ activation.requested ──▶ billing-service
   UI ◀──WS────      ▲                                          │
                     │                                          ▼
                     │                                    billing.events
                     │                                          │
                     ├──────────────────────────────────────────┤
                     │                                          ▼
                     │                                   provisioning-service
                     │                                          │
                     │                                    provisioning.events
                     │                                          │
                     ◀────── activation.events ◀────────────────┘
                                   │
                    ┌──────────────┼──────────────────┐
                    ▼              ▼                  ▼
          notification-service  crm-analytics   loyalty-service
                    │           (4 topics)       (4 topics)
                    ▼
                 Mailhog
```

## 2. Topics

Creados por `docker/create-topics.sh` (contenedor `kafka-init`): **3
particiones**, réplica 1, retención de **7 días**, `cleanup.policy=delete`.

| Topic | Productor | Consumidores |
| --- | --- | --- |
| `activation.requested` | activation-api | billing, provisioning, crm, loyalty |
| `billing.events` | billing-service | activation-api, crm, loyalty |
| `provisioning.events` | provisioning-service | activation-api, crm, loyalty |
| `activation.events` | activation-api | billing, provisioning, notification, crm, loyalty |
| `<topic>.dlq` | cada consumidor (vía `kafka-toolkit`) | inspección manual |

- **Clave de partición = `customerId`** (`partitionKey()` de `libs/contracts`):
  todos los eventos de un mismo cliente caen en la misma partición, con lo que
  se preserva su orden relativo.
- Las **DLQ** son topics aparte, no un topic de rechazo compartido: cada topic
  tiene su `<topic>.dlq` para poder rastrear de qué flujo vino el fallo.

## 3. Consumer groups

Cada servicio tiene su propio group. **NestJS agrega el sufijo `-server`** al
`KAFKA_GROUP_ID` declarado en el compose (el group real se ve así):

| Group real | Topicos asignados |
| --- | --- |
| `activation-api-consumer-server` | `billing.events`, `provisioning.events` |
| `billing-svc-server` | `activation.requested`, `activation.events` |
| `provisioning-svc-server` | `activation.requested`, `activation.events` |
| `notification-svc-server` | `activation.events` |
| `crm-analytics-svc-server` | los 4 topics |
| `loyalty-svc-server` (escenario 5) | los 4 topics |

Un mismo topic puede tener varios grupos (fan-out): cada group procesa el
mensaje una vez, y dentro del group cada partición va a una sola instancia.

> Al describir grupos con `kafka-consumer-groups.sh` hay que usar el nombre con
> el sufijo `-server`.

## 4. Flujo de la saga

1. `POST /activations` → `activation-api` persiste la activación (`PENDING`) y,
   en la **misma transacción**, encola `ActivationRequested` en su colección
   `outbox`.
2. Un **relay de outbox** publica el evento en `activation.requested`.
3. `billing-service` crea la cuenta (`CREATED`) y publica
   `BillingAccountCreated` (o `BillingFailed` si se simuló el fallo) en
   `billing.events`.
4. `provisioning-service` se dispara con `ActivationRequested`, simula un
   trabajo de 1–3 s y publica `ProvisioningCompleted` / `ProvisioningFailed` en
   `provisioning.events`.
5. `activation-api` consume `billing.events` y `provisioning.events`, acumula
   los resultados y publica `ActivationCompleted` (o `ActivationFailed` +
   compensaciones) en `activation.events`.
6. `notification-service` reacciona a `activation.events` y envía el email a
   Mailhog.

Las compensaciones del escenario de fallo (`BillingAccountCancelled`,
`ActivationFailed`) salen por los topics normales, **no por la DLQ**: son
fallos de negocio, no técnicos.

## 5. Bases de datos

Cada servicio tiene su propia base en el mismo Mongo (replica set `rs0`, un
nodo — lo exige Mongo para las transacciones):

| Base | Dueño | Colecciones relevantes |
| --- | --- | --- |
| `activation_db` | activation-api | `activations`, `outbox`, `processed_events` |
| `billing_db` | billing-service | `billing_accounts`, `pending_cancellations`, `outbox`, `processed_events` |
| `provisioning_db` | provisioning-service | `provisioning_orders`, `outbox`, `processed_events` |
| `notification_db` | notification-service | `notifications`, `processed_events` |
| `crm_analytics_db` | crm-analytics | `event_log`, `processed_events` |
| `loyalty_db` | loyalty | `loyalty_events`, `processed_events` |

El `_id` de la activación es su `correlationId`; las cuentas, órdenes y
notificaciones guardan `activationId`, de modo que **todo se puede rastrear
con un solo valor**.

## 6. Patrones de resiliencia

Todo el código de resiliencia vive en `libs/kafka-toolkit` y se usa desde
`libs/contracts` para los tipos; los servicios no lo reimplementan.

### Outbox transaccional

El efecto en Mongo y la escritura del evento a publicar ocurren en la **misma
transacción** (por eso el replica set). Un relay publica después. Nunca se
pierde un evento por caída entrecribe y publicar.

### Idempotencia por `eventId` (RNF-03)

`IdempotencyGuard.process(eventId, { transactional })`:

- registra el `eventId` en `processed_events` (índice único + TTL de 7 días,
  igual que la retención de los topicos) **dentro de la misma transacción** que
  el efecto;
- si el `eventId` ya existe, devuelve `duplicate` y el servicio no repite
  cuentas, órdenes ni emails.

### Reintentos y DLQ (RNF-04)

`consumeWithResilience(...)` envuelve al handler de cada evento:

- reintenta con espera **1 s → 2 s → 4 s** (3 intentos);
- si se agotan, publica el mensaje original en `<topic>.dlq` con los headers
  `x-original-topic`, `x-error-message`, `x-error-reason`, `x-failed-at`;
- **nunca deja el offset sin confirmar**: la partición sigue avanzando y el
  resto del flujo continúa.

### Commit de offset

NestJS usa `consumer.run({ eachMessage })` con kafkajs, que resuelve el offset
**después** de que el handler termina. Si el handler falla, kafkajs vuelve a
entregar el mensaje; el reintento lo absorbe `consumeWithResilience` antes de
que el error llegue a kafkajs.

### Fan-out (RF-10)

Un mismo topic puede tener varios consumer groups. `crm-analytics` y `loyalty`
consumen los 4 topicos con grupos propios, sin que el resto de los servicios se
entere.

### Replay del log (RF-10 / escenario 5)

Un group **nuevo** sin offsets arranca desde el inicio del topic. En kafkajs
`fromBeginning` es una opción de `subscribe()` por topic (no del objeto
`consumer`), por lo que se configura así:

```ts
consumer: { groupId: process.env.KAFKA_GROUP_ID ?? 'loyalty-svc' },
subscribe: { fromBeginning: true },
```

`loyalty-service` viaja detrás del perfil `loyalty` del compose para que **no**
arranque en el `docker compose up` normal.

## 7. Contratos (`libs/contracts`)

Única fuente de verdad de los eventos:

- `Topics`: nombres de los 4 topicos y sus DLQ;
- `DomainEvent<T>`: sobre común `eventId`, `eventType`, `version`,
  `occurredAt`, `correlationId`, `customerId`, `source`, `payload`;
- `createEvent(...)`: genera el sobre con `correlationId = activationId`;
- `partitionKey(event)`: clave de partición (`customerId`).

La versión del contrato viaja en el sobre (`version`), de modo que un contrato
nuevo pueda convivir con consumidores viejos (RNF-07).

## 8. Resiliencia de la demo (del cuadro de riesgos)

- **Kafka tarda en arrancar**: `healthcheck` en `kafka` y `mongo`, y
  `depends_on: condition: service_healthy` / `service_completed_successfully`
  en todos los servicios → `docker compose up` sin pasos manuales.
- **Rebalanceo lento al escalar**: se explica en vivo como parte del escenario
  4 (varios segundos de pausa al entrar la segunda instancia).
- **Transacciones de Mongo**: replica set de un nodo desde el inicio.
- **kafkajs con mantenimiento limitado**: aislado en `libs/kafka-toolkit` para
  poder reemplazarlo si la POC pasa a piloto.
