import mongoose, { Schema, type Model } from 'mongoose';

/**
 * Documento de la colección `loyalty_events` (loyalty-service).
 *
 * Escenario 5 de la demo: un consumidor NUEVO con group propio
 * (`loyalty-svc`) y `fromBeginning: true` repite todo el log desde el
 * inicio. eventId es único: si el replay se repite no duplica puntos.
 */
export interface LoyaltyEvent {
  eventId: string;
  eventType: string;
  correlationId: string;
  customerId: string;
  source: string;
  topic: string;
  occurredAt: string;
  receivedAt: string;
}

const schema = new Schema<LoyaltyEvent>(
  {
    eventId: { type: String, required: true, unique: true },
    eventType: { type: String, required: true, index: true },
    correlationId: { type: String, required: true, index: true },
    customerId: { type: String, required: true, index: true },
    source: { type: String, required: true },
    topic: { type: String, required: true },
    occurredAt: { type: String, required: true },
    receivedAt: { type: String, required: true },
  },
  { versionKey: false },
);

export function createLoyaltyEventModel(
  connection: mongoose.Connection,
  name = 'loyalty_events',
): Model<LoyaltyEvent> {
  return (
    (connection.models[name] as Model<LoyaltyEvent>) ??
    connection.model<LoyaltyEvent>(name, schema, name)
  );
}
