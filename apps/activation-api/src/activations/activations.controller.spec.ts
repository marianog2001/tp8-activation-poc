import { Test, TestingModule } from '@nestjs/testing';
import { vi } from 'vitest';

import { ActivationsController } from './activations.controller.js';
import { ActivationsService } from './activations.service.js';

describe('ActivationsController', () => {
  let controller: ActivationsController;

  const activationsService = {
    create: vi.fn(),
    findOne: vi.fn(),
    handleBillingEvent: vi.fn(),
    handleProvisioningEvent: vi.fn(),
  };

  const kafkaClient = {
    emit: vi.fn(() => ({ subscribe: vi.fn() })),
  };

  beforeEach(async () => {
    vi.clearAllMocks();

    const module: TestingModule = await Test.createTestingModule({
      controllers: [ActivationsController],
      providers: [
        { provide: ActivationsService, useValue: activationsService },
        { provide: 'ACTIVATION_KAFKA', useValue: kafkaClient },
      ],
    }).compile();

    controller = module.get<ActivationsController>(ActivationsController);
  });

  it('should be defined', () => {
    expect(controller).toBeDefined();
  });

  it('responde 202 con activationId y estado PENDING (RF-02)', async () => {
    activationsService.create.mockResolvedValue({
      activationId: 'act-1',
      status: 'PENDING',
    });

    const result = await controller.create({
      customerId: 'C-1234',
      planId: 'PLAN DIGITAL',
      simulateFailure: 'none',
    });

    expect(result).toEqual({ activationId: 'act-1', status: 'PENDING' });
    expect(activationsService.create).toHaveBeenCalledTimes(1);
  });

  it('rechaza un body inválido (RF-01)', async () => {
    await expect(
      controller.create({ customerId: '', planId: '' }),
    ).rejects.toThrow();
    expect(activationsService.create).not.toHaveBeenCalled();
  });
});
