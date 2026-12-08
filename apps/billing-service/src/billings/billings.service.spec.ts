import { Test, TestingModule } from '@nestjs/testing';
import { vi } from 'vitest';

import { BillingsService } from './billings.service.js';

describe('BillingsService', () => {
  let service: BillingsService;

  const kafkaClient = {
    emit: vi.fn(() => ({ subscribe: vi.fn() })),
  };

  beforeEach(async () => {
    const module: TestingModule = await Test.createTestingModule({
      providers: [
        BillingsService,
        { provide: 'BILLING_KAFKA', useValue: kafkaClient },
      ],
    }).compile();

    service = module.get<BillingsService>(BillingsService);
  });

  it('should be defined', () => {
    expect(service).toBeDefined();
  });

  it('expone los handlers de la saga (RF-04 y RF-06)', () => {
    expect(typeof service.handleActivationRequested).toBe('function');
    expect(typeof service.handleActivationFailed).toBe('function');
  });
});
