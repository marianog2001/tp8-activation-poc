import mongoose, { Schema, type Model } from 'mongoose';

/**
 * Documento de la colección `event_log` (crm-analytics).
 *
 * RF-10: copia de cada evento recibido. eventId es único (idempotencia)
 * y correlationId está indexado para reprocesar el historial de una
 * activación desde el inicio.
 */
export interface EventLog {
  eventId: string;
  eventType: string;
  version: number;
  correlationId: string;
  customerId: string;
  source: string;
  topic: string;
  occurredAt: string;
  receivedAt: string;
  payload: Record<string, unknown>;
}

const schema = new Schema<EventLog>(
  {
    eventId: { type: String, required: true, unique: true },
    eventType: { type: String, required: true, index: true },
    version: { type: Number, required: true },
    correlationId: { type: String, required: true, index: true },
    customerId: { type: String, required: true, index: true },
    source: { type: String, required: true },
    topic: { type: String, required: true },
    occurredAt: { type: String, required: true },
    receivedAt: { type: String, required: true },
    payload: { type: Schema.Types.Mixed, required: true },
  },
  { versionKey: false },
);

export function createEventLogModel(
  connection: mongoose.Connection,
  name = 'event_log',
): Model<EventLog> {
  return (connection.models[name] as Model<EventLog>) ??
    connection.model<EventLog>(name, schema, name);
}
