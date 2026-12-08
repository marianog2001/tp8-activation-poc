import type { ToolkitLogger } from './logger.js';
import { consoleLogger } from './logger.js';

/**
 * Esperas crecientes entre reintentos: 1 s, 2 s, 4 s.
 * RNF-04: un mensaje que sigue fallando va a la DLQ, no bloquea la partición.
 */
export const DEFAULT_RETRY_DELAYS_MS = [1_000, 2_000, 4_000] as const;

export interface RetryOptions {
  /** Cantidad de reintentos después del primer intento. Por defecto 3. */
  maxRetries?: number;
  /** Esperas entre reintentos. Por defecto [1000, 2000, 4000]. */
  delaysMs?: readonly number[];
  /** Inyección para testear sin esperar de verdad. */
  sleep?: (ms: number) => Promise<void>;
  logger?: ToolkitLogger;
  /** Contexto para el log (por ejemplo, el eventType o el eventId). */
  label?: string;
}

const defaultSleep = (ms: number): Promise<void> =>
  new Promise((resolve) => setTimeout(resolve, ms));

/**
 * Ejecuta `fn` reintentando ante errores técnicos con espera creciente.
 *
 * Lanza el último error cuando se agotan los reintentos: el llamador
 * decide si manda el mensaje a la DLQ.
 *
 * Los errores de negocio simulados (simulateFailure) no deben llegar acá:
 * se resuelven publicando BillingFailed / ProvisioningFailed.
 */
export async function withRetries<T>(
  fn: () => Promise<T>,
  options: RetryOptions = {},
): Promise<T> {
  const {
    maxRetries = 3,
    delaysMs = DEFAULT_RETRY_DELAYS_MS,
    sleep = defaultSleep,
    logger = consoleLogger,
    label = 'mensaje',
  } = options;

  let lastError: unknown;

  for (let attempt = 0; attempt <= maxRetries; attempt++) {
    try {
      return await fn();
    } catch (error) {
      lastError = error;

      if (attempt === maxRetries) {
        break;
      }

      const delay = delaysMs[attempt] ?? delaysMs[delaysMs.length - 1] ?? 1_000;
      logger.warn(
        `[kafka-toolkit] ${label}: intento ${attempt + 1} falló, reintento en ${delay} ms`,
        error instanceof Error ? error.message : error,
      );
      await sleep(delay);
    }
  }

  throw lastError;
}
