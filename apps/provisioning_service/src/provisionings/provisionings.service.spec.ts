import { Test, TestingModule } from '@nestjs/testing';
import { ProvisioningsService } from './provisionings.service.js';

describe('ProvisioningsService', () => {
  let service: ProvisioningsService;

  beforeEach(async () => {
    const module: TestingModule = await Test.createTestingModule({
      providers: [ProvisioningsService],
    }).compile();

    service = module.get<ProvisioningsService>(ProvisioningsService);
  });

  it('should be defined', () => {
    expect(service).toBeDefined();
  });
});
