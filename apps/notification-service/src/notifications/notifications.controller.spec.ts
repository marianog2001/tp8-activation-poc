import { Test, TestingModule } from '@nestjs/testing';
import { vi } from 'vitest';

import { NotificationsController } from './notifications.controller.js';
import { NotificationsService } from './notifications.service.js';

describe('NotificationsController', () => {
  let controller: NotificationsController;

  const notificationsService = {
    handleActivationEvent: vi.fn(),
    handleAnyActivationEvent: vi.fn(),
  };

  const kafkaClient = {
    emit: vi.fn(() => ({ subscribe: vi.fn() })),
  };

  beforeEach(async () => {
    const module: TestingModule = await Test.createTestingModule({
      controllers: [NotificationsController],
      providers: [
        { provide: NotificationsService, useValue: notificationsService },
        { provide: 'NOTIFICATION_KAFKA', useValue: kafkaClient },
      ],
    }).compile();

    controller = module.get<NotificationsController>(NotificationsController);
  });

  it('should be defined', () => {
    expect(controller).toBeDefined();
  });

  it('procesa ActivationCompleted enviando email (RF-07)', async () => {
    const message = {
      eventId: 'e-1',
      correlationId: 'act-1',
      customerId: 'C-1',
      eventType: 'ActivationCompleted',
      version: 1,
      occurredAt: new Date().toISOString(),
      source: 'activation-api',
      payload: { planId: 'PLAN DIGITAL' },
    };

    const context = {
      getMessage: () => ({ value: message, headers: {} }),
    };

    await controller.handleActivationEvent(
      message as never,
      context as never,
    );

    expect(
      notificationsService.handleAnyActivationEvent,
    ).toHaveBeenCalledWith(message);
  });
});
