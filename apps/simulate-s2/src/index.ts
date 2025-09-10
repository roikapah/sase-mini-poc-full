import { z } from "zod";
import { createLogger } from "@poc/logger";
import { parseEnv } from "@poc/config";
import { Kafka } from "kafkajs";
import { request } from "undici";

const Env = z.object({
  MODE: z.enum(["direct", "http"]).default("http"),
  AWS_REGION: z.string().min(1),
  KAFKA_BROKERS: z.string().optional(),
  PRODUCER_API_URL: z.string().optional()
});
const env = parseEnv(Env);
const log = createLogger("simulate-s2");

const payload = {
  tenant_id: "t-123",
  scope: { type: "group", id: "g-42" },
  seq: Math.floor(Math.random() * 10000),
  hash: Math.random().toString(16).slice(2),
  meta: { paths: { blob: "/tenant/t-123/group/g-42/policy/v/<hash>.json" } },
  writer_region: process.env.AWS_REGION,
  updated_at: new Date().toISOString()
};

async function viaHttp() {
  const url = env.PRODUCER_API_URL!;
  log.info({ url, payload }, "Sending policy.build via HTTP producer API");
  const res = await request(url, { method: "POST", body: JSON.stringify(payload), headers: { "content-type": "application/json" } });
  const text = await res.body.text();
  log.info({ status: res.statusCode, text }, "Producer API response");
}

async function viaKafka() {
  const brokers = (env.KAFKA_BROKERS || "").split(",").filter(Boolean);
  if (!brokers.length) throw new Error("KAFKA_BROKERS is required for MODE=direct");
  const kafka = new Kafka({ clientId: "simulate-s2", brokers, ssl: true });
  const producer = kafka.producer({ allowAutoTopicCreation: false });
  await producer.connect();
  await producer.send({ topic: "policy.build", messages: [{ key: "t-123|group|g-42", value: JSON.stringify(payload) }] });
  log.info("Produced policy.build to MSK");
  await producer.disconnect();
}

(async () => {
  if (env.MODE === "http") await viaHttp(); else await viaKafka();
})().catch((e) => { log.error({ err: e }, "simulate-s2 failed"); process.exit(1); });
