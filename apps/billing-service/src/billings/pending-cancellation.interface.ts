import mongoose, { Schema, type Model } from 'mongoose';

/**
 * Marcador de compensación pendiente (caso borde del documento).
 *
 * Si ActivationFailed llega ANTES de que billing cree la cuenta, no hay
 * nada que anular en ese momento. Se deja registrado acá y, cuando la
 * cuenta se cree igual, se anula de inmediato.
 */
export interface PendingCancellation {
  activationId: string;
  correlationId: string;
  reason: string;
  at: string;
}

const schema = new Schema<PendingCancellation>(
  {
    activationId: { type: String, required: true, unique: true },
    correlationId: { type: String, required: true },
    reason: { type: String, required: true },
    at: { type: String, required: true },
  },
  { versionKey: false },
);

export function createPendingCancellationsModel(
  connection: mongoose.Connection,
  name = 'pending_cancellations',
): Model<PendingCancellation> {
  return (connection.models[name] as Model<PendingCancellation>) ??
    connection.model<PendingCancellation>(name, schema, name);
}
