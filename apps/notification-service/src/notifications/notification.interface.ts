import mongoose, { Schema, type Model } from 'mongoose';

/**
 * Documento de la colección `notifications` (notification).
 * Un email por activación y tipo de evento (índice compuesto).
 */
export interface Notification {
  _id: string;
  activationId: string;
  customerId: string;
  eventType: string;
  subject: string;
  to: string;
  sentAt: string;
}

const schema = new Schema<Notification>(
  {
    _id: { type: String, required: true },
    activationId: { type: String, required: true },
    customerId: { type: String, required: true },
    eventType: { type: String, required: true },
    subject: { type: String, required: true },
    to: { type: String, required: true },
    sentAt: { type: String, required: true },
  },
  { versionKey: false },
);

// RF-07: un email por activación y tipo de evento.
schema.index({ activationId: 1, eventType: 1 }, { unique: true });

export function createNotificationsModel(
  connection: mongoose.Connection,
  name = 'notifications',
): Model<Notification> {
  return (connection.models[name] as Model<Notification>) ??
    connection.model<Notification>(name, schema, name);
}
