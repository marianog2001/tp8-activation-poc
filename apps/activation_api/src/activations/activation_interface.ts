export interface Activation {
  activationId: string;
  customerId: string;
  planId: string;
  failMode: 'none' | 'billing' | 'provisioning';
  status: 'PENDING' | 'IN_PROGRESS' | 'ACTIVE' | 'FAILED';
  billingStatus:'PENDING' | 'SUCCEEDED' | 'FAILED';
  provisioningStatus:'PENDING' | 'SUCCEEDED' | 'FAILED';
  history: {
    eventType: string;
    at: string;
  }[];
}