# POC · Activación de servicios con Kafka

TP avanzado de Sistemas Distribuidos — saga de activación de un servicio de
telecomunicaciones coordinada **únicamente por eventos en Kafka**, sin
llamadas directas entre servicios.

## Arquitectura

```
                 ┌──────────────┐
   UI ──HTTP────▶│ activation-api│──┐
   UI ◀──WS──────│  (saga/REST)  │  │ activation.requested
                 └──────▲───────┘  ├──────────────▶ billing-service ──┐
                        │          │                    │            │
        billing.events  │          │                    │            │
        provisioning.   │          │                    ▼            ▼
        events          │          │              billing.events   (Mongo)
                        │          │
                        │          │          provisioning-service ──┐
                        │          │                    │            ▼
                        │          │              provisioning.events
                        │          │                                (Mongo)
                        │          │
                        │          │ activation.events
                        │          ├──────────────▶ notification-service ─▶ Mailhog
                        │          │
                        │          ├──────────────▶ crm-analytics-service ─┐
                        │          │                    lee los 4 topics   │  fan-out:
                        │          ├──────────────▶ loyalty-service ───────┤  grupos nuevos
                        │          │                    (escenario 5)      │  que leen los
                        ▼          │                                       │  4 topics
                   demo-ui ◀───────┘  (timeline en vivo por WebSocket)
```

- **6 servicios NestJS + 1 UI React**: `activation-api`, `billing-service`,
  `provisioning-service`, `notification-service`, `crm-analytics-service`,
  `loyalty-service` (escenario 5) y `demo-ui`.
- **4 topics** (+ sus DLQ): `activation.requested`, `billing.events`,
  `provisioning.events`, `activation.events`.
- **MongoDB en replica set**: cada servicio tiene su propia base; las
  transacciones habilitan el patrón **outbox** y la **idempotencia**.
- **Contratos compartidos** en `libs/contracts` (sobre común, versionado) y
  utilidades de resiliencia en `libs/kafka-toolkit`.

Documentación detallada: [`docs/architecture.md`](docs/architecture.md) ·
[`docs/demo-script.md`](docs/demo-script.md)

## Requisitos

- Docker + Docker Compose
- Node.js 24+ (solo para desarrollo local)

## Levantar todo

```bash
docker compose up --build
```

Sin pasos manuales: el compose crea los topics, inicializa el replica set de
Mongo y levanta 5 servicios + la UI + infraestructura. El sexto servicio
(`loyalty`, escenario 5) queda fuera a propósito y se levanta con
`--profile loyalty` cuando toca.

| Servicio            | URL                              |
| ------------------- | -------------------------------- |
| Demo UI             | http://localhost:5173            |
| activation-api      | http://localhost:3000            |
| crm-analytics       | http://localhost:3010/events     |
| loyalty (esc. 5)    | http://localhost:3011/rewards    |
| Kafka UI            | http://localhost:8080            |
| Mailhog (emails)    | http://localhost:8025            |
| MongoDB             | localhost:27017 (`rs0`)          |
| Kafka               | localhost:9092 (ext) / kafka:29092 (int) |

## Escenarios de demo

El guion completo, con los comandos exactos y los criterios de aceptación,
está en [`docs/demo-script.md`](docs/demo-script.md).

1. **Camino feliz** — crear una activación con `simulateFailure: none`:
   la timeline muestra `ActivationRequested → BillingAccountCreated →
   ProvisioningCompleted → ActivationCompleted` y llega el email a Mailhog.
   *Concepto: fan-out.*
2. **Fallo y compensación** — `simulateFailure: billing` (o `provisioning`):
   se publica `BillingFailed`, la saga termina en `FAILED` y se emite
   `ActivationFailed`. *Concepto: saga sin llamadas directas.*
3. **Servicio caído** — `docker compose stop notification-service`, crear 3
   activaciones, volver a arrancarlo: Kafka UI muestra `lag = 3` y al volver
   llegan los 3 emails. *Concepto: offset.*
4. **Escalar** — `docker compose up -d --scale billing-service=2`: el group
   `billing-svc-server` reparte sus 6 asignaciones entre 2 consumidores y no
   se procesa nada dos veces. *Concepto: consumer group y particiones.*
5. **Nuevo consumidor (replay)** — `docker compose --profile loyalty up -d
   --build loyalty-service`: un group nuevo (`loyalty-svc-server`) lee desde el
   inicio los 4 topicos, reconstruye todo el historial en `loyalty_db` y no
   toca a los demás consumidores. *Concepto: replay del log.*

`crm-analytics-service` es el otro consumidor de los 4 topicos (RF-10): deja
toda la historia en `event_log` con índice único en `eventId`.

### API REST

```bash
# Crear activación (RF-01/RF-02): responde 202 Accepted
curl -X POST http://localhost:3000/activations \
  -H "Content-Type: application/json" \
  -d '{"customerId":"C-1234","planId":"PLAN DIGITAL","simulateFailure":"none"}'

# Estado + historial (RF-09)
curl http://localhost:3000/activations/<activationId>
```

## Requerimientos y cómo se cumplen

Numeración según el enunciado (05 Requerimientos).

### Funcionales

| RF | Requerimiento | Implementación |
| --- | -------------- | -------------- |
| RF-01 | UI para crear una activación (`customerId`, `planId`, modo de fallo) | `apps/demo-ui`: formulario con selector de fallo |
| RF-02 | `POST /activations` → 202 con `activationId` y `PENDING` | `ActivationsService.create()` responde 202 sin esperar a los demás servicios |
| RF-03 | activation-api publica `ActivationRequested` | outbox transaccional + relay cada 500 ms |
| RF-04 | billing y provisioning procesan el mismo evento en paralelo y publican su resultado | dos consumidores del mismo topic; cada uno publica su evento |
| RF-05 | Con ambos OK → `ACTIVE` + `ActivationCompleted` | agregador en activation-api |
| RF-06 | Si alguno falla → `FAILED` + `ActivationFailed` y billing anula la cuenta | compensación en billing (incluye el caso borde con `pending_cancellations`) |
| RF-07 | notification envía un email por cada `ActivationCompleted` o `ActivationFailed` | Mailhog, 1 email por evento |
| RF-08 | Timeline en tiempo real vía WebSocket | `@WebSocketGateway` + socket.io en la UI |
| RF-09 | `GET /activations/:id` devuelve estado e historial | estado + `steps` + `history` |
| RF-10 | crm-analytics registra todos los eventos y puede reprocesar desde el inicio | `event_log` (índice único en `eventId`), group nuevo con `fromBeginning` |

### No funcionales

| RNF | Requerimiento | Implementación |
| --- | -------------- | -------------- |
| RNF-01 | Todo el entorno se levanta con `docker compose up` | healthchecks + `depends_on: service_healthy` / `service_completed_successfully` |
| RNF-02 | Clave de partición = `customerId` | `partitionKey()` de `libs/contracts` en todos los productores |
| RNF-03 | Cada consumidor es idempotente | `IdempotencyGuard`: `eventId` en `processed_events` (índice único + TTL 7 días) en la misma transacción que el efecto |
| RNF-04 | Un mensaje que falla 3 veces va a la DLQ y no bloquea la partición | `withRetries` (1 s, 2 s, 4 s) → `<topic>.dlq` con `x-error-message`, `x-original-topic`, `x-error-reason`, `x-failed-at` |
| RNF-05 | Si un servicio se cae y vuelve, procesa lo pendiente sin perder nada | offsets en el consumer group (verificado con lag 3 → 0) |
| RNF-06 | Todos los eventos llevan `correlationId` | `correlationId = activationId` en el sobre, y `activationId` en cuenta, orden y notificación |
| RNF-07 | Contratos en una librería compartida y con versión | `libs/contracts` (`DomainEvent`, `Topics`, `version` en el sobre) |

## Desarrollo local (sin Docker para los servicios)

```bash
docker compose up -d kafka kafka-init mongo mailhog   # solo infraestructura

cd libs/contracts && npm install && npm run build
cd ../kafka-toolkit && npm install && npm run build

cd ../../apps/activation-api && npm install && npm run start:dev
# ... ídem para los demás servicios, y demo-ui con:
cd ../demo-ui && npm install && VITE_API_URL=http://localhost:3000 npm run dev
```

## Estructura

```
├── apps/
│   ├── activation-api/          # saga + REST + WebSocket (único punto de entrada)
│   ├── billing-service/         # crea/anula cuentas de facturación
│   ├── provisioning-service/    # aprueba con retardo 1–3 s
│   ├── notification-service/    # emails vía Mailhog
│   ├── crm-analytics-service/   # solo lectura: registra todos los eventos
│   ├── loyalty-service/         # escenario 5: replay del log (perfil "loyalty")
│   └── demo-ui/                 # React + Vite: formulario + timeline en vivo
├── libs/
│   ├── contracts/               # sobre común, payloads, topics, createEvent()
│   └── kafka-toolkit/           # idempotencia, reintentos, DLQ, outbox, Mongo
├── docker/
│   ├── create-topics.sh         # crea los 4 topics + DLQ, 3 particiones
│   └── Dockerfile.* / nginx     # builds multi-etapa
├── docs/
│   ├── architecture.md          # arquitectura, topics, groups, patrones
│   └── demo-script.md           # guion de la demo (5 escenarios, <15 min)
├── scripts/                     # smoke-test.ps1 (escenarios 1–3 + RF-07/RF-10)
└── docker-compose.yml           # entorno completo
```
