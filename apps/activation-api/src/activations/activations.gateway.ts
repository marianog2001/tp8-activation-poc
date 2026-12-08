import { Injectable } from '@nestjs/common';
import {
  WebSocketGateway,
  WebSocketServer,
} from '@nestjs/websockets';
import type { Server } from 'socket.io';
import type { Activation } from './activation_interface.js';

/**
 * RF-08: la UI muestra cada evento de la activación en una timeline,
 * en tiempo real, vía WebSocket.
 *
 * Cada cambio de estado de la saga se emite a todos los navegadores
 * conectados; la UI filtra por correlationId (= activationId).
 */
@Injectable()
@WebSocketGateway({
  cors: { origin: '*' },
  path: '/socket.io',
})
export class ActivationsGateway {
  @WebSocketServer()
  server: Server | undefined;

  /** Emite el estado completo de la activación después de cada cambio. */
  emitActivationChanged(activation: Activation): void {
    this.server?.emit('activation.changed', {
      correlationId: activation._id,
      customerId: activation.customerId,
      planId: activation.planId,
      status: activation.status,
      steps: activation.steps,
      history: activation.history,
      at: new Date().toISOString(),
    });
  }

  /** Emite un evento puntual de la timeline (para verlos llegar uno a uno). */
  emitTimelineEvent(
    correlationId: string,
    eventType: string,
    detail?: Record<string, unknown>,
  ): void {
    this.server?.emit('activation.event', {
      correlationId,
      eventType,
      at: new Date().toISOString(),
      ...detail,
    });
  }
}
