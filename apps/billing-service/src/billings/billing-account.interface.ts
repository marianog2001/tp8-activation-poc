import mongoose, { Schema, type Model } from 'mongoose';

/** Estados posibles de la cuenta de facturación simulada. */
export type BillingAccountStatus = 'CREATED' | 'CANCELLED';

/**
 * Documento de la colección `billing_accounts` (billing).
 * activationId es único: dos cuentas para la misma activación son un bug.
 */
export interface BillingAccount {
  _id: string;
  billingAccountId: string;
  activationId: string;
  customerId: string;
  planId: string;
  status: BillingAccountStatus;
  createdAt: string;
  updatedAt: string;
}

const schema = new Schema<BillingAccount>(
  {
    _id: { type: String, required: true },
    billingAccountId: { type: String, required: true },
    activationId: { type: String, required: true, unique: true },
    customerId: { type: String, required: true, index: true },
    planId: { type: String, required: true },
    status: {
      type: String,
      enum: ['CREATED', 'CANCELLED'],
      required: true,
    },
    createdAt: { type: String, required: true },
    updatedAt: { type: String, required: true },
  },
  { versionKey: false },
);

export function createBillingAccountsModel(
  connection: mongoose.Connection,
  name = 'billing_accounts',
): Model<BillingAccount> {
  return (connection.models[name] as Model<BillingAccount>) ??
    connection.model<BillingAccount>(name, schema, name);
}
