import { Kafka } from "kafkajs";
export const handler = async (event: any) => {
  const body = typeof event.body === "string" ? JSON.parse(event.body) : (event.body || {});
  const brokersStr = process.env.KAFKA_BROKERS;
  if (!brokersStr) return { statusCode: 500, body: "Missing KAFKA_BROKERS" };
  const brokers = brokersStr.split(",").filter(Boolean);
  const kafka = new Kafka({ clientId: "lambda-producer", brokers, ssl: true });
  const producer = kafka.producer({ allowAutoTopicCreation: true });
  await producer.connect();
  await producer.send({
    topic: process.env.KAFKA_TOPIC || "policy.build",
    messages: [{ key: `${body.tenant_id}|${body.scope?.type}|${body.scope?.id}`, value: JSON.stringify(body) }]
  });
  await producer.disconnect();
  return { statusCode: 200, body: JSON.stringify({ ok: true }) };
};
