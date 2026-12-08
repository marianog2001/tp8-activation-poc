import { Controller, Get } from '@nestjs/common';

/**
 * Healthcheck simple para el healthcheck de docker compose.
 * Devuelve 200 siempre que el proceso esté vivo.
 */
@Controller()
export class HealthController {
  @Get('health')
  health() {
    return { status: 'ok', service: 'activation-api' };
  }
}
