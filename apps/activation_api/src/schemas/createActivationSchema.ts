import z from 'zod';

const createActivationSchema = z.object ({

    customerId:z.string(),
    planId:z.string(),
    failMode: z.enum(['none', 'billing', 'provisioning'])


});

export {createActivationSchema}