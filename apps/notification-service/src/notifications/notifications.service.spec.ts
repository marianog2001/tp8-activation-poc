import { Test, TestingModule } from '@nestjs/testing';
import { vi } from 'vitest';

import { NotificationsService } from './notifications.service.js';

describe('NotificationsService', () => {
  let service: NotificationsService;

  beforeEach(async () => {
    const module: TestingModule = await Test.createTestingModule({
      providers: [NotificationsService],
    }).compile();

    service = module.get<NotificationsService>(NotificationsService);
  });

  it('should be defined', () => {
    expect(service).toBeDefined();
  });

  it('expone el handler de eventos (RF-07)', () => {
    expect(typeof service.handleActivationEvent).toBe('function');
    expect(typeof service.handleAnyActivationEvent).toBe('function');
  });
});
