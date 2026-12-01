import { Controller } from '@nestjs/common';
import { EventPattern, Payload } from '@nestjs/microservices';
import { ProvisioningsService } from './provisionings.service.js';

@Controller()
export class ProvisioningsController {
    constructor(private readonly provisioningsService: ProvisioningsService) {}

    @EventPattern('activation.requested')
    handleBillingEvent(@Payload() message: any) {
        this.provisioningsService.handleActivationRequested(message);
    }
  @EventPattern('activation.events')
  async handleActivationEvent(@Payload() message: any) {
    if (message.eventType === 'ActivationFailed') {
      await this.provisioningsService.handleActivationFailed(message);
    }
  }

}
