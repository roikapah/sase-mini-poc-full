import { mqtt, iot } from "aws-iot-device-sdk-v2";
import { z } from "zod";
import { parseEnv } from "@poc/config";
import { createLogger } from "@poc/logger";

const Env = z.object({
  AWS_REGION: z.string().min(1),
  IOT_ENDPOINT: z.string().min(1),
  MQTT_TOPIC: z.string().default("GroupA")
});
const env = parseEnv(Env);
const log = createLogger("agent");

async function connect() {
  log.info("Agent starting…");
  const config = iot.AwsIotMqttConnectionConfigBuilder.new_with_websockets({ region: env.AWS_REGION })
    .with_clean_session(true)
    .with_client_id(`agent-${Math.floor(Math.random()*1e6)}`)
    .with_endpoint(env.IOT_ENDPOINT)
    .build();
  const client = new mqtt.MqttClient();
  const connection = client.new_connection(config);
  connection.on("connect", () => log.info("Connected to IoT Core"));
  connection.on("disconnect", () => log.warn("Disconnected from IoT Core"));
  connection.on("error", (e) => log.error({ err: e }, "MQTT error"));
  await connection.connect();
  log.info({ topic: env.MQTT_TOPIC }, "Subscribing to topic…");
  await connection.subscribe(env.MQTT_TOPIC, mqtt.QoS.AtLeastOnce, (_topic, payload) => {
    try {
      const msg = JSON.parse(Buffer.from(payload).toString("utf-8"));
      log.info({ msg }, "Received bump");
      log.debug("Compare seq/hash to local cache (dummy)");
      log.debug("If newer: would fetch blob/apply/save prev (dummy)");
    } catch (e) { log.error({ err: e }, "Failed to parse message"); }
  });
  log.info("Subscribed. Waiting for bumps…");
}
connect().catch((e) => { log.error({ err: e }, "Fatal error in agent"); process.exit(1); });
