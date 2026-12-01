import { Controller } from '@nestjs/common';
import { EventPattern, Payload } from '@nestjs/microservices';
import { BillingsService } from './billings.service.js';

@Controller()
export class BillingsController {
  constructor(private readonly billingsService: BillingsService) {}

  @EventPattern('activation.requested')
  handleActivationRequested(@Payload() message: any) {
    this.billingsService.handleActivationRequested(message);
  }

  @EventPattern('activation.events')
  async handleActivationEvent(@Payload() message: any) {
    if (message.eventType === 'ActivationFailed') {
      await this.billingsService.handleActivationFailed(message);
    }
  }
}
