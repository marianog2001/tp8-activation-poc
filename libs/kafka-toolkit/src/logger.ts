/** Logger mínimo que acepta cualquier logger de NestJS o `console`. */
export interface ToolkitLogger {
  log(...args: unknown[]): void;
  warn(...args: unknown[]): void;
  error(...args: unknown[]): void;
}

export const consoleLogger: ToolkitLogger = console;
