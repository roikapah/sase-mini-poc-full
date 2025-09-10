import pino from "pino";
export function createLogger(service: string) {
  const level = process.env.LOG_LEVEL || "debug";
  return pino({ level, base: { service } });
}
