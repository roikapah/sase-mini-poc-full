import { z } from "zod";
import * as dotenv from "dotenv";
dotenv.config();
export const CommonEnv = z.object({
  LOG_LEVEL: z.string().default("debug"),
  AWS_REGION: z.string().min(1)
});
export type CommonEnv = z.infer<typeof CommonEnv>;
export function parseEnv<T extends z.ZodRawShape>(shape: z.ZodObject<T>) {
  const base = CommonEnv.parse(process.env);
  const specific = shape.parse(process.env);
  return Object.assign({}, base, specific) as (CommonEnv & z.infer<typeof shape>);
}
