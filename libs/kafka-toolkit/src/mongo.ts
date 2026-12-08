import mongoose from 'mongoose';
import type { ToolkitLogger } from './logger.js';
import { consoleLogger } from './logger.js';

export interface MongoConnectionOptions {
  /** URI completa, ej: mongodb://mongo:27017/?replicaSet=rs0 */
  uri: string;
  /** Nombre de la base: una por servicio (la POC no lee la base de otro). */
  dbName: string;
  logger?: ToolkitLogger;
}

/**
 * Conecta el servicio a su propia base de MongoDB y espera a que el
 * servidor esté listo (reintenta en vez de caer si Mongo arranca después).
 *
 * Devuelve la conexión, que los servicios usan para arrancar el relé de
 * outbox y para crear el guard de idempotencia.
 */
export async function connectMongo(
  options: MongoConnectionOptions,
): Promise<mongoose.Connection> {
  const { uri, dbName, logger = consoleLogger } = options;

  const maxAttempts = 30;
  let lastError: unknown;

  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    try {
      await mongoose.connect(uri, { dbName });
      logger.log(`[mongo] conectado a "${dbName}"`);
      return mongoose.connection;
    } catch (error) {
      lastError = error;
      logger.warn(
        `[mongo] no se pudo conectar a "${dbName}" (intento ${attempt}/${maxAttempts})`,
        error instanceof Error ? error.message : error,
      );
      await new Promise((resolve) => setTimeout(resolve, 2_000));
    }
  }

  throw lastError;
}
