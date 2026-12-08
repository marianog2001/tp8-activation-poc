import { Test, TestingModule } from '@nestjs/testing';
import { vi } from 'vitest';

import { ProvisioningsService } from './provisionings.service.js';

describe('ProvisioningsService', () => {
  let service: ProvisioningsService;

  const kafkaClient = {
    emit: vi.fn(() => ({ subscribe: vi.fn() })),
  };

  beforeEach(async () => {
    const module: TestingModule = await Test.createTestingModule({
      providers: [
        ProvisioningsService,
        { provide: 'PROVISIONING_KAFKA', useValue: kafkaClient },
      ],
    }).compile();

    service = module.get<ProvisioningsService>(ProvisioningsService);
  });

  it('should be defined', () => {
    expect(service).toBeDefined();
  });

  it('expone los handlers de la saga (RF-04)', () => {
    expect(typeof service.handleActivationRequested).toBe('function');
    expect(typeof service.handleActivationFailed).toBe('function');
  });
});
