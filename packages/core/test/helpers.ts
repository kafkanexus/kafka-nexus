import { KafkaClientManager } from "../src/index.js";
import { FakeKafkaCluster } from "../src/testing/index.js";

export function setup(opts: { secret?: string } = {}) {
  const cluster = new FakeKafkaCluster();

  const manager = new KafkaClientManager({
    kafkaFactory: () => cluster.kafka(),
    healthTimeoutMs: 500,
    settleDelayMs: 1,
  });

  manager.registerCluster(
    opts.secret
      ? {
          id: "c1",
          bootstrapServers: ["broker-1:9092"],
          securityProtocol: "SASL_SSL",
          sasl: { mechanism: "plain", username: "svc", password: opts.secret },
        }
      : { id: "c1", bootstrapServers: ["broker-1:9092"] },
  );

  return { cluster, manager, admin: manager.admin("c1"), consumers: manager.consumers("c1") };
}
