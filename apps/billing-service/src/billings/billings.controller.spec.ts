import { Test, TestingModule } from '@nestjs/testing';
import { vi } from 'vitest';

import { BillingsController } from './billings.controller.js';
import { BillingsService } from './billings.service.js';

describe('BillingsController', () => {
  let controller: BillingsController;

  const billingsService = {
    handleActivationRequested: vi.fn(),
    handleActivationFailed: vi.fn(),
  };

  const kafkaClient = {
    emit: vi.fn(() => ({ subscribe: vi.fn() })),
  };

  beforeEach(async () => {
    const module: TestingModule = await Test.createTestingModule({
      controllers: [BillingsController],
      providers: [
        { provide: BillingsService, useValue: billingsService },
        { provide: 'BILLING_KAFKA', useValue: kafkaClient },
      ],
    }).compile();

    controller = module.get<BillingsController>(BillingsController);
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

    expect(billingsService.handleActivationRequested).toHaveBeenCalledWith(
      message,
    );
  });

  it('ignora eventos que no son ActivationFailed', async () => {
    const message = {
      eventId: 'e-2',
      correlationId: 'act-1',
      customerId: 'C-1',
      eventType: 'ActivationCompleted',
      version: 1,
      occurredAt: new Date().toISOString(),
      source: 'activation-api',
      payload: { planId: 'P' },
    };

    const context = {
      getMessage: () => ({ value: message, headers: {} }),
    };

    await controller.handleActivationEvent(message as never, context as never);

    expect(billingsService.handleActivationFailed).not.toHaveBeenCalled();
  });
});
