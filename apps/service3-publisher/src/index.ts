import { S3Client, PutObjectCommand, HeadObjectCommand } from "@aws-sdk/client-s3";
import { z } from "zod";
import { parseEnv } from "@poc/config";
import { createLogger } from "@poc/logger";
import { createKafka, ensureTopic } from "@poc/kafka";
import crypto from "node:crypto";

const Env = z.object({
  AWS_REGION: z.string().min(1),
  POLICY_BUCKET: z.string().min(3),
  KAFKA_BROKERS: z.string().min(1),
  KAFKA_TOPIC: z.string().default("policy.publish"),
  KAFKA_BUILD_TOPIC: z.string().default("policy.build"),
  KAFKA_CLIENT_ID: z.string().default("service3-publisher"),
  KAFKA_GROUP_ID: z.string().default("service3-publisher-cg")
});

const env = parseEnv(Env);
const log = createLogger("service3-publisher");
const s3 = new S3Client({ region: env.AWS_REGION });

type Scope = { tenantId: string; kind: "group" | "user"; id: string };

function sha256Hex(data: string | Buffer) {
  return crypto.createHash("sha256").update(data).digest("hex");
}

async function putS3IfAbsent(key: string, body: string) {
  try {
    await s3.send(new HeadObjectCommand({ Bucket: env.POLICY_BUCKET, Key: key }));
    log.info({ step: "s3.exists", key }, "Object already exists; skipping write");
    return false;
  } catch (e: any) {
    if (e?.$metadata?.httpStatusCode === 404) {
      await s3.send(
        new PutObjectCommand({ Bucket: env.POLICY_BUCKET, Key: key, Body: body, ContentType: "application/json" })
      );
      return true;
    }
    throw e;
  }
}

async function processBuildEvent(build: any) {
  const scope: Scope = build.scope ?? { tenantId: "t-123", kind: "group", id: "g-42" };
  const ts = new Date().toISOString();
  // Build a dummy policy if missing; include rules array as in example
  const rules = build.policy?.rules ?? [
    { action: "deny", app: "facebook", time: "work-hours" },
    { action: "allow", app: "slack" }
  ];
  const seq = build.seq ?? Math.floor(Math.random() * 10000);
  // Compute hash from the stable part of the policy (rules)
  const hash = sha256Hex(JSON.stringify(rules)).slice(0, 8);
  const blobObj = { tenant_id: scope.tenantId, scope: { type: scope.kind, id: scope.id }, seq, hash, rules };
  const blob = JSON.stringify(blobObj);

  // Key layout: policies/<tenant_id>/<group|user>/<id>/policy/v/<hash>.json
  const baseKey = `policies/${scope.tenantId}/${scope.kind}/${scope.id}/policy/v/${hash}.json`;
  const manifest = {
    version: 1,
    createdAt: ts,
    scope,
    hash,
    blobKey: baseKey,
    meta: build.meta ?? {}
  };
  const manifestKey = baseKey.replace(/\.json$/, ".manifest.json");

  log.debug({ step: "s3.put.pre", key: baseKey, size: blob.length }, "Uploading policy blob");
  const wroteBlob = await putS3IfAbsent(baseKey, blob);
  if (wroteBlob) {
    log.info({ step: "s3.put.ok", key: baseKey }, "Uploaded policy blob");
  }

  log.debug({ step: "s3.put.pre", key: manifestKey }, "Uploading manifest");
  const wroteManifest = await putS3IfAbsent(manifestKey, JSON.stringify(manifest));
  if (wroteManifest) {
    log.info({ step: "s3.put.ok", key: manifestKey }, "Uploaded manifest");
  }

  return { scope, hash, ts, manifestKey };
}

async function main() {
  log.info("Service3 Publisher starting");
  log.debug(
    "Responsibilities: consume policy.build, write blob+manifest to S3, publish policy.publish"
  );

  const brokers = env.KAFKA_BROKERS.split(",");
  const kafka = createKafka({ clientId: env.KAFKA_CLIENT_ID, brokers, ssl: true });
  const admin = kafka.admin();
  const consumer = kafka.consumer({ groupId: env.KAFKA_GROUP_ID });
  const producer = kafka.producer();

  await admin.connect();
  log.debug("Connected to Kafka admin");
  await ensureTopic(admin, env.KAFKA_TOPIC, { "cleanup.policy": "compact" });
  await ensureTopic(admin, env.KAFKA_BUILD_TOPIC);
  log.info({ publish: env.KAFKA_TOPIC, build: env.KAFKA_BUILD_TOPIC }, "Ensured Kafka topics");
  await admin.disconnect();

  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic: env.KAFKA_BUILD_TOPIC, fromBeginning: true });
  log.info({ topic: env.KAFKA_BUILD_TOPIC }, "Subscribed to Kafka policy.build");

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const value = message.value?.toString() || "{}";
      const key = message.key?.toString();
      log.debug({ topic, partition, offset: message.offset, key, value }, "Received policy.build");
      try {
        const buildEvt = JSON.parse(value);
        const result = await processBuildEvent(buildEvt);
        const publishEvt = {
          scope: result.scope,
          hash: result.hash,
          ts: result.ts,
          manifestKey: result.manifestKey
        };
        await producer.send({ topic: env.KAFKA_TOPIC, messages: [{ key, value: JSON.stringify(publishEvt) }] });
        log.info({ step: "kafka.publish", topic: env.KAFKA_TOPIC, key, hash: result.hash }, "Published policy.publish");
      } catch (e: any) {
        log.error({ err: e, offset: message.offset }, "Failed to process policy.build");
      }
    }
  });
}

main().catch((e) => {
  log.error({ err: e }, "Fatal error in service3-publisher");
  process.exit(1);
});
