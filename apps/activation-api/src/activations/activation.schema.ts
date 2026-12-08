import mongoose, { Schema, type Model } from 'mongoose';
import type { Activation, ActivationStatus, StepStatus } from './activation_interface.js';

const STEP_STATUSES: StepStatus[] = ['PENDING', 'OK', 'FAILED'];
const STATUSES: ActivationStatus[] = ['PENDING', 'IN_PROGRESS', 'ACTIVE', 'FAILED'];

const stepSchema = new Schema(
  {
    status: { type: String, enum: STEP_STATUSES, required: true },
    at: { type: String },
  },
  { _id: false },
);

const historySchema = new Schema(
  {
    eventType: { type: String, required: true },
    at: { type: String, required: true },
  },
  { _id: false },
);

const activationSchema = new Schema<Activation>(
  {
    // activationId: el documento entero se identifica por él (índice primario).
    _id: { type: String, required: true },
    customerId: { type: String, required: true, index: true },
    planId: { type: String, required: true },
    simulateFailure: {
      type: String,
      enum: ['none', 'billing', 'provisioning'],
      required: true,
    },
    status: { type: String, enum: STATUSES, required: true },
    steps: {
      billing: { type: stepSchema, required: true },
      provisioning: { type: stepSchema, required: true },
    },
    history: { type: [historySchema], default: [] },
    createdAt: { type: String, required: true },
    updatedAt: { type: String, required: true },
  },
  { versionKey: false },
);

export function createActivationsModel(
  connection: mongoose.Connection,
  name = 'activations',
): Model<Activation> {
  return (connection.models[name] as Model<Activation>) ??
    connection.model<Activation>(name, activationSchema, name);
}
