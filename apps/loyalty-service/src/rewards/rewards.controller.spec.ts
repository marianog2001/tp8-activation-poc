import { describe, expect, it, vi } from 'vitest';

import { RewardsController } from './rewards.controller.js';
import { RewardsService } from './rewards.service.js';

describe('RewardsController', () => {
  const rewardsService = {
    findAll: vi.fn().mockResolvedValue([]),
    record: vi.fn().mockResolvedValue(undefined),
  };
  const kafkaClient = {
    emit: vi.fn().mockReturnValue({
      subscribe: vi.fn(),
    }),
  };

  const controller = new RewardsController(
    rewardsService as unknown as RewardsService,
    kafkaClient as never,
  );

  const context = {
    getMessage: () => ({
      value: Buffer.from('{}'),
      headers: { correlationId: Buffer.from('act-1') },
    }),
  };

  const message = {
    eventId: 'ev-1',
    eventType: 'ActivationRequested',
    version: 1,
    correlationId: 'act-1',
    customerId: 'C-1',
    source: 'activation-api',
    occurredAt: '2026-01-01T00:00:00Z',
    payload: {},
  };

  it('consume los cuatro topics (escenario 5)', () => {
    expect(typeof controller.onActivationRequested).toBe('function');
    expect(typeof controller.onBillingEvent).toBe('function');
    expect(typeof controller.onProvisioningEvent).toBe('function');
    expect(typeof controller.onActivationEvent).toBe('function');
  });

  it('registra cada evento recibido (replay)', async () => {
    await controller.onActivationRequested(
      message as never,
      context as never,
    );

    expect(rewardsService.record).toHaveBeenCalledWith(message, expect.anything());
  });

  it('GET /rewards devuelve la lista', async () => {
    await expect(controller.findAll()).resolves.toEqual([]);
  });
});
