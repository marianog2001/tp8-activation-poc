import mongoose, { Schema, type Model } from 'mongoose';

/** Estados de la orden de aprovisionamiento simulada. */
export type ProvisioningOrderStatus = 'PENDING' | 'COMPLETED' | 'FAILED';

/**
 * Documento de la colección `provisioning_orders` (provisioning).
 * activationId es único: una orden por activación.
 */
export interface ProvisioningOrder {
  _id: string;
  orderId: string;
  activationId: string;
  customerId: string;
  planId: string;
  status: ProvisioningOrderStatus;
  createdAt: string;
  updatedAt: string;
}

const schema = new Schema<ProvisioningOrder>(
  {
    _id: { type: String, required: true },
    orderId: { type: String, required: true },
    activationId: { type: String, required: true, unique: true },
    customerId: { type: String, required: true, index: true },
    planId: { type: String, required: true },
    status: {
      type: String,
      enum: ['PENDING', 'COMPLETED', 'FAILED'],
      required: true,
    },
    createdAt: { type: String, required: true },
    updatedAt: { type: String, required: true },
  },
  { versionKey: false },
);

export function createProvisioningOrdersModel(
  connection: mongoose.Connection,
  name = 'provisioning_orders',
): Model<ProvisioningOrder> {
  return (connection.models[name] as Model<ProvisioningOrder>) ??
    connection.model<ProvisioningOrder>(name, schema, name);
}
