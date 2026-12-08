import type { FailMode } from './activation_interface.js';

export class createActivationDto {
  customerId: string;
  planId: string;
  /** 'none' | 'billing' | 'provisioning' — forzado de fallo, solo demo. */
  simulateFailure: FailMode;
}
