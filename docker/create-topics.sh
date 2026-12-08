#!/usr/bin/env bash
# Crea los topics de negocio de la POC con sus DLQ.
#
# Todos: 3 particiones, 1 de replicación (broker único), retención de 7 días
# y clave = customerId (la clave la pone el productor, no el topic).
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP:-localhost:9092}"
PARTITIONS="${TOPIC_PARTITIONS:-3}"
RETENTION_MS=$((7 * 24 * 60 * 60 * 1000))

# En la imagen apache/kafka los scripts viven en /opt/kafka/bin; se añade al
# PATH por si no lo está, para poder llamarlos sin ruta absoluta.
export PATH="/opt/kafka/bin:${PATH}"

# Topic de negocio + su DLQ.
TOPICS=(
  activation.requested
  billing.events
  provisioning.events
  activation.events
)

create_topic() {
  local topic="$1"

  kafka-topics.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --create \
    --if-not-exists \
    --topic "$topic" \
    --partitions "$PARTITIONS" \
    --replication-factor 1 \
    --config "retention.ms=${RETENTION_MS}" \
    --config "cleanup.policy=delete"

  echo "Topic creado: $topic ($PARTITIONS particiones, retención 7d)"
}

echo "Esperando a Kafka en ${BOOTSTRAP}..."
until kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --list >/dev/null 2>&1; do
  sleep 2
done

for topic in "${TOPICS[@]}"; do
  create_topic "$topic"
  create_topic "${topic}.dlq"
done

echo "Topics actuales:"
kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --list
