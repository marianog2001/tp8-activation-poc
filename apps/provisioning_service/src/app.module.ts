import { Module } from '@nestjs/common';
import { AppController } from './app.controller.js';
import { AppService } from './app.service.js';
import { ProvisioningsController } from './provisionings/provisionings.controller.js';
import { ProvisioningsService } from './provisionings/provisionings.service.js';

@Module({
  imports: [],
  controllers: [AppController, ProvisioningsController],
  providers: [AppService, ProvisioningsService],
})
export class AppModule {}
