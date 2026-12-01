import { Test, TestingModule } from '@nestjs/testing';
import { ProvisioningsController } from './provisionings.controller.js';

describe('ProvisioningsController', () => {
  let controller: ProvisioningsController;

  beforeEach(async () => {
    const module: TestingModule = await Test.createTestingModule({
      controllers: [ProvisioningsController],
    }).compile();

    controller = module.get<ProvisioningsController>(ProvisioningsController);
  });

  it('should be defined', () => {
    expect(controller).toBeDefined();
  });
});
