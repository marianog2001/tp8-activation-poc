import { Test, TestingModule } from '@nestjs/testing';
import { vi } from 'vitest';

import { ActivationsService } from './activations.service.js';
import { ActivationsGateway } from './activations.gateway.js';

describe('ActivationsService', () => {
  let service: ActivationsService;

  const kafkaClient = {
    emit: vi.fn(() => ({ subscribe: vi.fn() })),
  };

  const gateway = {
    emitActivationChanged: vi.fn(),
    emitTimelineEvent: vi.fn(),
  };

  beforeEach(async () => {
    const module: TestingModule = await Test.createTestingModule({
      providers: [
        ActivationsService,
        { provide: 'ACTIVATION_KAFKA', useValue: kafkaClient },
        { provide: ActivationsGateway, useValue: gateway },
      ],
    }).compile();

    service = module.get<ActivationsService>(ActivationsService);
  });

  it('should be defined', () => {
    expect(service).toBeDefined();
  });

  it('expone create y findOne (RF-02 y RF-09)', () => {
    expect(typeof service.create).toBe('function');
    expect(typeof service.findOne).toBe('function');
  });
});
