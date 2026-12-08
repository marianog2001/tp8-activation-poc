import type { ClientSession, Model } from 'mongoose';
import type { ToolkitLogger } from './logger.js';
import { consoleLogger } from './logger.js';

/**
 * Documento de outbox: eventos pendientes de publicar.
 * Se guarda en la MISMA transacción que el estado de la activación,
 * así nunca se pierde uno si el servicio se cae antes de publicar.
 */
export interface OutboxDoc {
  topic: string;
  key: string;
  value: Record<string, unknown>;
  status: 'PENDING' | 'SENT';
  createdAt: Date;
  sentAt?: Date;
  attempts: number;
  lastError?: string;
}

export type OutboxPublishFn = (
  topic: string,
  message: { key: string; value: Record<string, unknown> },
) => Promise<void>;

export interface OutboxOptions {
  model: Model<OutboxDoc>;
  publish: OutboxPublishFn;
  /** Frecuencia del relé. El documento pide 500 ms. */
  intervalMs?: number;
  /** Cuántos pendientes se publican por tick. */
  batchSize?: number;
  logger?: ToolkitLogger;
}

/**
 * Outbox transaccional (decisión técnica 3).
 *
 * Sin outbox, si activation-api guarda en Mongo y se cae antes de publicar,
 * el evento se pierde. Con outbox, el evento se encola en la misma
 * transacción que el estado; un relé lo lee cada 500 ms, lo publica y lo
 * marca como enviado.
 *
 * Publicar puede repetirse si el proceso muere entre el publish y el mark
 * (entrega "al menos una vez"): la idempotencia de los consumidores absorbe
 * la duplicación.
 */
export class OutboxRelay {
  private timer: NodeJS.Timeout | undefined;
  private running = false;
  private readonly intervalMs: number;
  private readonly batchSize: number;
  private readonly logger: ToolkitLogger;

  constructor(private readonly options: OutboxOptions) {
    this.intervalMs = options.intervalMs ?? 500;
    this.batchSize = options.batchSize ?? 50;
    this.logger = options.logger ?? consoleLogger;
  }

  /**
   * Encola un evento para publicar. Recibe la sesión de la transacción del
   * negocio para que estado y evento se guarden juntos o no juntos.
   */
  async enqueue(
    record: Pick<OutboxDoc, 'topic' | 'key' | 'value'>,
    session?: ClientSession,
  ): Promise<void> {
    await this.options.model.create(
      [
        {
          ...record,
          status: 'PENDING',
          createdAt: new Date(),
          attempts: 0,
        },
      ],
      session ? { session } : undefined,
    );
  }

  /** Arranca el relé periódico. */
  start(): void {
    if (this.timer) {
      return;
    }

    this.timer = setInterval(() => {
      void this.flush().catch((error) => {
        this.logger.error('[outbox] error en el relé:', error);
      });
    }, this.intervalMs);

    // No impide que el proceso termine en desarrollo.
    this.timer.unref?.();
  }

  stop(): void {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = undefined;
    }
  }

  /** Publica todos los pendientes. Expuesto para tests y para forzar un flush. */
  async flush(): Promise<number> {
    if (this.running) {
      return 0;
    }

    this.running = true;

    try {
      const pending = await this.options.model
        .find({ status: 'PENDING' })
        .sort({ createdAt: 1 })
        .limit(this.batchSize)
        .lean();

      let published = 0;

      for (const doc of pending) {
        try {
          await this.options.publish(doc.topic, {
            key: doc.key,
            value: doc.value,
          });

          await this.options.model.updateOne(
            { _id: doc._id, status: 'PENDING' },
            { $set: { status: 'SENT', sentAt: new Date() } },
          );

          published++;
        } catch (error) {
          const message =
            error instanceof Error ? error.message : String(error);

          await this.options.model.updateOne(
            { _id: doc._id },
            {
              $inc: { attempts: 1 },
              $set: { lastError: message.slice(0, 500) },
            },
          );

          this.logger.warn(
            `[outbox] no se pudo publicar en ${doc.topic}:`,
            message,
          );
        }
      }

      return published;
    } finally {
      this.running = false;
    }
  }
}
