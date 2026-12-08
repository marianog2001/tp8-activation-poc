import { Test, TestingModule } from '@nestjs/testing';
import { vi } from 'vitest';

import { ProvisioningsController } from './provisionings.controller.js';
import { ProvisioningsService } from './provisionings.service.js';

describe('ProvisioningsController', () => {
  let controller: ProvisioningsController;

  const provisioningsService = {
    handleActivationRequested: vi.fn(),
    handleActivationFailed: vi.fn(),
  };

  const kafkaClient = {
    emit: vi.fn(() => ({ subscribe: vi.fn() })),
  };

  beforeEach(async () => {
    const module: TestingModule = await Test.createTestingModule({
      controllers: [ProvisioningsController],
      providers: [
        { provide: ProvisioningsService, useValue: provisioningsService },
        { provide: 'PROVISIONING_KAFKA', useValue: kafkaClient },
      ],
    }).compile();

    controller = module.get<ProvisioningsController>(ProvisioningsController);
  });

  it('should be defined', () => {
    expect(controller).toBeDefined();
  });

  it('reacciona a ActivationRequested (RF-04)', async () => {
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

    await controller.handleActivationRequested(
      message as never,
      context as never,
    );

    expect(provisioningsService.handleActivationRequested).toHaveBeenCalledWith(
      message,
    );
  });
});
