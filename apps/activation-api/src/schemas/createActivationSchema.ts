import { z } from 'zod';

/**
 * RF-01: la UI permite crear una activación indicando customerId, planId
 * y un modo de fallo opcional (ninguno, billing, provisioning).
 */
const createActivationSchema = z.object({
  customerId: z.string().min(1),
  planId: z.string().min(1),
  simulateFailure: z.enum(['none', 'billing', 'provisioning']).default('none'),
});

export { createActivationSchema };
