import { Test, TestingModule } from '@nestjs/testing';
import { vi } from 'vitest';

import { EventLogsService } from './event-logs.service.js';
import { EventLogsController } from './event-logs.controller.js';
import { AppController } from '../app.controller.js';
import { AppService } from '../app.service.js';

describe('EventLogsController', () => {
  let controller: EventLogsController;

  const eventLogsService = {
    record: vi.fn(),
    findAll: vi.fn(),
    historyByCorrelation: vi.fn(),
  };

  const kafkaClient = {
    emit: vi.fn(() => ({ subscribe: vi.fn() })),
  };

  beforeEach(async () => {
    const module: TestingModule = await Test.createTestingModule({
      controllers: [EventLogsController, AppController],
      providers: [
        { provide: EventLogsService, useValue: eventLogsService },
        { provide: 'CRM_KAFKA', useValue: kafkaClient },
        AppService,
      ],
    }).compile();

    controller = module.get<EventLogsController>(EventLogsController);
  });

  it('should be defined', () => {
    expect(controller).toBeDefined();
  });

  it('registra cada evento recibido (RF-10)', async () => {
    const message = {
      eventId: 'e-1',
      correlationId: 'act-1',
      customerId: 'C-1',
      eventType: 'ActivationRequested',
      version: 1,
      occurredAt: new Date().toISOString(),
      source: 'activation-api',
      payload: {
        planId: 'P',
        channel: 'web',
        simulateFailure: 'none',
      },
    };

    const context = {
      getMessage: () => ({ value: message, headers: {} }),
    };

    await controller.onActivationRequested(message as never, context as never);

    expect(eventLogsService.record).toHaveBeenCalledWith(
      message,
      'activation.requested',
    );
  });
});
