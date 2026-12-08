# Guión de la demo — 5 escenarios en menos de 15 minutos

Pantalla dividida: **Demo UI** (http://localhost:5173) a la izquierda,
**Kafka UI** (http://localhost:8080) a la derecha. Mailhog en
http://localhost:8025.

Cada escenario demuestra un concepto de Kafka. Los tiempos de la tabla son
presupuesto, no promesa: el total da holgado en 15 minutos.

| # | Escenario | Concepto | Tiempo |
| --- | --- | --- | --- |
| 0 | Levantamiento | healthcheck + `depends_on` | 2 min |
| 1 | Camino feliz | Fan-out | 2 min |
| 2 | Fallo y compensación | Saga sin llamadas directas | 2 min |
| 3 | Servicio caído | Offset: nadie pierde mensajes | 3 min |
| 4 | Escalar billing | Consumer group y particiones | 3 min |
| 5 | Nuevo consumidor `loyalty` | Replay del log | 3 min |

---

## 0. Levantamiento

```bash
docker compose up --build
```

Todo sale sin pasos manuales: `kafka-init` crea los 4 topicos + sus DLQ, Mongo
inicializa el replica set y los servicios esperan a que estén `healthy`.

**Se ve:** todos los contenedores en verde en `docker compose ps`.

> El escenario 5 necesita el servicio `loyalty` **fuera** de este levantamiento
> (llega después, en el paso 5).

---

## 1. Escenario 1 — camino feliz (fan-out)

**Qué se hace:** contratar un plan sin fallo.

```bash
curl -X POST http://localhost:3000/activations \
  -H "Content-Type: application/json" \
  -d '{"customerId":"C-1001","planId":"PLAN DIGITAL","simulateFailure":"none"}'
```

(o completar el formulario en la Demo UI).

**Qué se ve:**

- Timeline en verde con 4 eventos:
  `ActivationRequested → BillingAccountCreated → ProvisioningCompleted → ActivationCompleted`
- estado final `ACTIVE` en `GET /activations/<id>`
- email **"Activación completada"** en Mailhog
- Kafka UI: los 4 topicos con mensajes nuevos

**Concepto:** *fan-out* — un evento, varias reacciones: billing, provisioning,
notification, crm y loyalty reaccionan al mismo flujo sin que nadie los llame.

---

## 2. Escenario 2 — fallo y compensación

**Qué se hace:** contratar con fallo en billing:

```bash
curl -X POST http://localhost:3000/activations \
  -H "Content-Type: application/json" \
  -d '{"customerId":"C-1002","planId":"PLAN DIGITAL","simulateFailure":"billing"}'
```

**Qué se ve:**

- `BillingFailed` en `billing.events`
- `ActivationFailed` en `activation.events`
- estado final `FAILED`
- email de error en Mailhog

**Concepto:** *saga sin llamadas directas* — cada servicio reacciona a
eventos y las compensaciones viajan por los mismos topics. También se puede
repetir con `simulateFailure: provisioning` (provisioning tarda 1–3 s y
publica `ProvisioningFailed`).

---

## 3. Escenario 3 — servicio caído (offset)

**Qué se hace:**

```bash
docker compose stop notification-service
# crear 3 activaciones (escenario 1, 3 veces)
docker compose start notification-service
```

**Qué se ve:**

- en Kafka UI, el group `notification-svc-server` muestra **lag = 3**
- al volver el servicio, el lag baja a **0** y llegan los 3 emails a Mailhog

**Concepto:** *offset* — nadie pierde mensajes: el consumidor retoma donde
quedó.

---

## 4. Escenario 4 — escalar billing (consumer group y particiones)

**Qué se hace:**

```bash
docker compose up -d --scale billing-service=2
```

**Qué se ve:**

- dos contenedores `activation-poc-billing-service-*`
- en Kafka UI (o con el comando de abajo), el group `billing-svc-server` reparte
  sus **6 asignaciones (3 topicos × 3 particiones) entre 2 consumidores**
- crear una activación nueva: se procesa una sola vez, sin duplicados

```bash
docker exec tp8-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group billing-svc-server
```

**Concepto:** *consumer group y particiones*. Hay una pausa de unos segundos
mientras ocurre el rebalanceo: es esperado y forma parte de la demo.

Para volver a una instancia:

```bash
docker compose up -d --scale billing-service=1
```

---

## 5. Escenario 5 — nuevo consumidor `loyalty` (replay del log)

Cierra la demo con algo que con APIs directas no se puede hacer.

**Qué se hace:**

```bash
docker compose --profile loyalty up -d --build loyalty-service
```

**Qué se ve:**

- en Kafka UI, el group `loyalty-svc-server` arranca con **lag = todos los
  mensajes históricos** de los 4 topicos y baja a **0**
- en los logs: `Replay: <eventType> (<correlationId>) de <source>` por cada
  evento del historial
- `GET http://localhost:3011/rewards` devuelve todo el historial
- los demás consumidores no se enteran: su lag sigue en 0 y no se repite
  ningún email ni cuenta

**Concepto:** *replay del log* — un group nuevo sin offsets arranca desde el
inicio del topic (`fromBeginning` en `subscribe()`), reconstruye el estado
completo y no toca a los demás consumidores.

---

## Criterios de aceptación y cómo comprobarlos

| Criterio | Comprobación |
| --- | --- |
| `docker compose up` levanta todo sin pasos manuales | paso 0 |
| Los 5 escenarios en menos de 15 minutos | cronómetro del guion |
| Reenviar un evento ya procesado no duplica | ver abajo |
| Un mensaje inválido termina en la DLQ y el flujo sigue | ver abajo |
| Todo se rastrea por `correlationId` | ver abajo |

### Reenvío sin duplicados (RNF-03)

```bash
# reenviar tal cual el primer evento del topic
docker exec tp8-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic activation.requested \
  --from-beginning --max-messages 1 --timeout-ms 8000 > /tmp/evt.json

docker exec -i tp8-kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:29092 --topic activation.requested < /tmp/evt.json
```

Los contadores no cambian (`billing_accounts`, `provisioning_orders`,
`activations`, `notifications`, `event_log`) y el log del consumidor muestra
`Evento <eventId> ya estaba, descartado`.

### Mensaje inválido → DLQ (RNF-04)

```bash
echo '{"correlationId":"dlq-demo","eventType":"BillingAccountCreated","payload":{}}' \
  | docker exec -i tp8-kafka /opt/kafka/bin/kafka-console-producer.sh \
      --bootstrap-server localhost:29092 --topic billing.events
```

Tras 1 s / 2 s / 4 s de reintentos, el mensaje aparece en `billing.events.dlq`
con los headers `x-original-topic`, `x-error-message`, `x-error-reason`,
`x-failed-at`, y una activación nueva sigue pasando a `ACTIVE`.

### Trazabilidad por `correlationId` (RNF-06)

```bash
# 4 eventos (uno por topic) + la activación, la cuenta, la orden y el email
docker exec tp8-mongo mongosh --quiet crm_analytics_db --eval \
  "db.event_log.find({correlationId:'<activationId>'},{eventType:1,topic:1,_id:0}).forEach(printjson)"
```

---

## Apéndice: comandos de apoyo

```bash
# Estado de todos los contenedores
docker compose ps

# Lag de un consumer group (¡ojo: el group real lleva el sufijo -server!)
docker exec tp8-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group loyalty-svc-server

# Contar mensajes de un topic
docker exec tp8-kafka /opt/kafka/bin/kafka-run-class.sh \
  org.apache.kafka.tools.GetOffsetShell --bootstrap-server localhost:9092 \
  --topic activation.requested

# Emails en Mailhog
curl -s http://localhost:8025/api/v2/messages?limit=10

# Reinicio total (borra datos)
docker compose --profile loyalty down -v
```
