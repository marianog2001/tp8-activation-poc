import { Controller, Get, Post, Body, Param } from '@nestjs/common';
import z from 'zod'; 
import { createActivationSchema } from '../schemas/createActivationSchema.js';
import { createActivationDto } from './activation_dto.js';
import { ActivationsService } from './activations.service.js';
import { EventPattern, Payload } from '@nestjs/microservices';

@Controller('activations')
export class ActivationsController {
    constructor(private readonly activationsService: ActivationsService) {}

    @Post()
    create(@Body({schema:createActivationSchema}) createActivationDto : createActivationDto) {

        const result = createActivationSchema.safeParse(createActivationDto);
        if (!result.success) {
            return {message:'Invalid request', errors: result.error.issues};
        }

        return this.activationsService.create(createActivationDto);
    }

    @Get(':id')
    findOne(@Param('id') id: string) {

        return this.activationsService.findOne(id)

    }

    @EventPattern('billing.events')
    async handleBillingEvent(@Payload() message: any) {
        if (message.eventType === 'BillingSucceeded') {
            await this.activationsService.handleBillingSucceeded(message);
        } else if (message.eventType === 'BillingFailed') {
            await this.activationsService.handleBillingFailed(message);
        } else {
            console.error('Evento de facturación no reconocido:', message);
        }
    }

    @EventPattern('provisioning.events')
    async handleProvisioningEvent(@Payload() message: any) {
        if (message.eventType === 'ProvisioningSucceeded') {
            await this.activationsService.handleProvisioningSucceeded(message);
        } else if (message.eventType === 'ProvisioningFailed') {
            await this.activationsService.handleProvisioningFailed(message);
        } else {
            console.error('Evento de aprovisionamiento no reconocido:', message);
        }
    }


}
