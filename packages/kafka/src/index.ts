import { Kafka, logLevel, Admin } from "kafkajs";
export type KafkaConfig = {
  clientId: string;
  brokers: string[];
  ssl?: boolean;
  sasl?: {
    mechanism: "plain" | "scram-sha-256" | "scram-sha-512" | "aws";
    username?: string;
    password?: string;
  };
};
export function createKafka(cfg: KafkaConfig) {
  return new Kafka({
    clientId: cfg.clientId,
    brokers: cfg.brokers,
    ssl: cfg.ssl ?? true,
    logLevel: logLevel.ERROR,
    sasl: cfg.sasl && cfg.sasl.mechanism !== "aws" ? {
      mechanism: cfg.sasl.mechanism,
      username: cfg.sasl.username!,
      password: cfg.sasl.password!
    } as any : undefined
  });
}
export async function ensureTopic(admin: Admin, topic: string, config: Record<string,string> = {}) {
  const topics = await admin.listTopics();
  if (!topics.includes(topic)) {
    await admin.createTopics({
      topics: [{
        topic,
        numPartitions: 3,
        replicationFactor: 2,
        configEntries: Object.entries(config).map(([name, value]) => ({ name, value }))
      }]
    });
  }
}
