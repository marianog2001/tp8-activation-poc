import { Controller } from '@nestjs/common';
import { EventPattern, Payload } from '@nestjs/microservices';
import { NotificationsService } from './notifications.service.js';

@Controller()
export class NotificationsController {
  constructor(
    private readonly notificationsService: NotificationsService,
  ) {}

  @EventPattern('activation.events')
  async handleActivationEvent(@Payload() message: any) {
    await this.notificationsService.handleActivationEvent(message);
  }
}
