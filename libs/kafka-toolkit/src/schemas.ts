import mongoose, { Schema, type Model } from 'mongoose';
import type { OutboxDoc } from './outbox.js';
import type { ProcessedEventDoc } from './idempotency.js';

/** 7 días, igual que la retención de los topics. */
const TTL_SECONDS = 7 * 24 * 60 * 60;

/**
 * Colección `outbox`: eventos pendientes de publicar.
 * Índice por status + createdAt, que es lo que consulta el relé.
 */
export function createOutboxModel(
  connection: mongoose.Connection,
  name = 'outbox',
): Model<OutboxDoc> {
  const schema = new Schema<OutboxDoc>({
    topic: { type: String, required: true },
    key: { type: String, required: true },
    value: { type: Schema.Types.Mixed, required: true },
    status: {
      type: String,
      enum: ['PENDING', 'SENT'],
      default: 'PENDING',
      required: true,
    },
    createdAt: { type: Date, required: true },
    sentAt: { type: Date },
    attempts: { type: Number, default: 0, required: true },
    lastError: { type: String },
  });

  schema.index({ status: 1, createdAt: 1 });

  // Si el modelo ya existe (tests que lo cargan dos veces), lo reusamos.
  return (connection.models[name] as Model<OutboxDoc>) ??
    connection.model<OutboxDoc>(name, schema, name);
}

/**
 * Colección `processed_events`: eventId ya procesados.
 * Índice único (la base de la idempotencia) + TTL de 7 días.
 */
export function createProcessedEventsModel(
  connection: mongoose.Connection,
  name = 'processed_events',
): Model<ProcessedEventDoc> {
  const schema = new Schema<ProcessedEventDoc>({
    // `unique: true` crea el índice único; no declararlo otra vez abajo.
    eventId: { type: String, required: true, unique: true },
    processedAt: { type: Date, required: true, default: () => new Date() },
  });

  // TTL de 7 días: un eventId más viejo ya no puede volver a llegar
  // (los topics retienen lo mismo), así la colección no crece sin límite.
  schema.index({ processedAt: 1 }, { expireAfterSeconds: TTL_SECONDS });

  return (connection.models[name] as Model<ProcessedEventDoc>) ??
    connection.model<ProcessedEventDoc>(name, schema, name);
}
