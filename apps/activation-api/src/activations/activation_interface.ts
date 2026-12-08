/** Estados de la activación (saga). */
export type ActivationStatus = 'PENDING' | 'IN_PROGRESS' | 'ACTIVE' | 'FAILED';

/** Estados posibles de un paso individual. */
export type StepStatus = 'PENDING' | 'OK' | 'FAILED';

/** Modo de fallo forzado desde la UI (solo para la demo). */
export type FailMode = 'none' | 'billing' | 'provisioning';

export interface ActivationStep {
  status: StepStatus;
  /** Momento en que el paso quedó OK o FAILED (ISO 8601). */
  at?: string;
}

export interface ActivationHistoryEntry {
  eventType: string;
  at: string;
}

/**
 * Documento de la colección `activations` (activation-api).
 *
 * Es el estado de la saga: activation-api junta acá los resultados de
 * billing y provisioning y decide si la activación terminó bien o mal.
 */
export interface Activation {
  /** activationId. Es también el correlationId de todos sus eventos. */
  _id: string;
  customerId: string;
  planId: string;
  simulateFailure: FailMode;
  status: ActivationStatus;
  steps: {
    billing: ActivationStep;
    provisioning: ActivationStep;
  };
  history: ActivationHistoryEntry[];
  createdAt: string;
  updatedAt: string;
}
