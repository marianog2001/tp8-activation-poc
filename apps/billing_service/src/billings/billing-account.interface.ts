export interface BillingAccount {
    billingAccountId:string;
  activationId: string;
  customerId: string;
  planId: string;
  status: 'CREATED' | 'CANCELLED';
  createdAt: string;
  cancelledAt?: string;
}