export class createActivationDto {
    customerId: string;
    planId: string;
    failMode: 'none' | 'billing' | 'provisioning';
}

