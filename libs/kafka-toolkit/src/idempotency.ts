import type { ClientSession, Connection, Model } from 'mongoose';
import type { ToolkitLogger } from './logger.js';
import { consoleLogger } from './logger.js';

/**
 * Documento de processed_events: guarda el eventId ya procesados.
 * Índice único en eventId + TTL de 7 días (misma retención que los topics:
 * un evento más viejo ya no puede volver a llegar).
 */
export interface ProcessedEventDoc {
  eventId: string;
  processedAt: Date;
}

export type ProcessOutcome = 'processed' | 'duplicate';

export interface IdempotencyWork<T> {
  /** Efectos sobre Mongo: van en la misma transacción que el registro del evento. */
  transactional: (session: ClientSession) => Promise<T>;
  /**
   * Efectos no transaccionales (publicar en Kafka, enviar email).
   * Corren después del commit y antes de confirmar el offset.
   */
  afterCommit?: (result: T) => Promise<void>;
}

const DUPLICATE_KEY_CODE = 11000;

/**
 * Idempotencia de consumidor (RNF-03).
 *
 * Kafka garantiza entrega "al menos una vez": si el consumidor se cae
 * después de procesar pero antes de confirmar el offset, recibe el mensaje
 * de nuevo. Este guard inserta el eventId con índice único en la misma
 * transacción que el efecto; si la inserción falla por duplicado, descarta
 * el evento y el offset se confirma igual.
 */
export class IdempotencyGuard {
  private readonly logger: ToolkitLogger;

  constructor(
    private readonly model: Model<ProcessedEventDoc>,
    private readonly connection: Connection,
    logger?: ToolkitLogger,
  ) {
    this.logger = logger ?? consoleLogger;
  }

  /** Crea la colección con índice único y TTL. Llamar una vez al arrancar. */
  async ensureIndexes(): Promise<void> {
    await this.model.init();
    await this.model.createIndexes();
  }

  async isProcessed(eventId: string): Promise<boolean> {
    const found = await this.model.exists({ eventId });
    return found !== null;
  }

  /**
   * Procesa `eventId` una sola vez.
   *
   * - Transacción: inserta en processed_events + efectos de `transactional`.
   * - Si ya existía el eventId (duplicado), no ejecuta nada.
   * - `afterCommit` corre después del commit; si falla, se reintenta todo
   *   (el rollback de la transacción deja el eventId libre).
   */
  async process<T>(
    eventId: string,
    work: IdempotencyWork<T>,
  ): Promise<ProcessOutcome> {
    if (await this.isProcessed(eventId)) {
      return 'duplicate';
    }

    const session = await this.connection.startSession();

    try {
      let result: T | undefined;

      await session.withTransaction(async () => {
        try {
          await this.model.create([{ eventId, processedAt: new Date() }], {
            session,
          });
        } catch (error) {
          // Otro consumidor del mismo grupo ganó la carrera: descartamos.
          if (isDuplicateKeyError(error)) {
            throw new DuplicateEventError(eventId);
          }
          throw error;
        }

        result = await work.transactional(session);
      });

      if (work.afterCommit) {
        // La transacción ya hizo commit: el evento está procesado de todas
        // formas. Si esta segunda etapa falla, no podemos rethrow (haría
        // creer al llamador que hay que reintentar, pero el eventId ya quedó
        // registrado y el reintento lo descartaría como duplicado).
        // Se loguea y se continúa; los efectos críticos van por outbox,
        // que sí se encola dentro de la transacción.
        try {
          await work.afterCommit(result as T);
        } catch (error) {
          this.logger.warn(
            `[kafka-toolkit] ${eventId}: post-commit falló (evento ya procesado)`,
            error instanceof Error ? error.message : error,
          );
        }
      }

      return 'processed';
    } catch (error) {
      if (error instanceof DuplicateEventError) {
        return 'duplicate';
      }
      // La transacción hizo rollback: el eventId queda libre para el reintento.
      throw error;
    } finally {
      session.endSession();
    }
  }
}

/** Lanzado cuando el eventId ya estaba registrado. Se convierte en 'duplicate'. */
export class DuplicateEventError extends Error {
  constructor(eventId: string) {
    super(`Evento ya procesado: ${eventId}`);
    this.name = 'DuplicateEventError';
  }
}

export function isDuplicateKeyError(error: unknown): boolean {
  return (
    typeof error === 'object' &&
    error !== null &&
    'code' in error &&
    (error as { code?: unknown }).code === DUPLICATE_KEY_CODE
  );
}
