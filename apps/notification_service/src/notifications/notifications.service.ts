import { Injectable } from '@nestjs/common';
import * as nodemailer from 'nodemailer';

@Injectable()
export class NotificationsService {
  private transporter = nodemailer.createTransport({
    host: 'localhost',
    port: 1025,
    secure: false,
  });

  async handleActivationEvent(message: any) {
    let subject: string;
    let text: string;

    if (message.eventType === 'ActivationCompleted') {
      subject = 'Activación completada';
      text = `Tu servicio se ha activado correctamente.

Identificador de activación: ${message.activationId}`;
    } else if (message.eventType === 'ActivationFailed') {
      subject = 'Activación fallida';
      text = `No fue posible completar la activación de tu servicio.

Identificador de activación: ${message.activationId}`;
    } else {
      console.log('Evento ignorado:', message.eventType);
      return;
    }

    await this.transporter.sendMail({
      from: 'notification-service@tp8.local',
      to: message.email ?? 'cliente@ejemplo.com',
      subject,
      text,
    });

    console.log(`Correo enviado para ${message.eventType}`);
  }
}
