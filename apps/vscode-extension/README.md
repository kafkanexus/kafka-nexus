# Kafka Nexus for VS Code

A fast, secure **Apache Kafka UI inside VS Code**. Browse brokers, topics and partitions, tail live messages (with Avro, Protobuf and JSON Schema decoding), produce messages, and watch consumer lag, without leaving your editor.

![Kafka Nexus dashboard in VS Code, tailing a topic](https://raw.githubusercontent.com/kafkanexus/kafka-nexus/main/docs/images/vscode-messages-dark.png)

## Features

- **Cluster overview:** brokers, controller, health, topic and partition counts.
- **Topics and partitions:** leader, replicas, ISR, offsets, under-replicated and offline partitions.
- **Live message tail** with bounded memory, JSON pretty-printing, headers, and Schema Registry decoding (Avro / Protobuf / JSON Schema). Tailing never touches a real consumer group's offsets.
- **Produce** text, binary or tombstone messages with keys, headers and partitions.
- **Consumer groups and lag** per partition, with a trend.
- **Topic configuration** with safe merge-updates, dry-run and confirmation for anything that can delete data.
- Follows your **editor theme** (light, dark, high contrast).

## Requirements

The extension is a client for a running **Kafka Nexus daemon**, which is the only component that talks to Kafka. Run one locally or on a server you can reach; see the [getting started guide](https://github.com/kafkanexus/kafka-nexus/blob/main/docs/getting-started.md).

## Use it

1. Set **Kafka Nexus: Daemon Url** (`kafkaNexus.daemonUrl`, default `http://127.0.0.1:4000`).
2. If the daemon requires a token, run **Kafka Nexus: Set Daemon API Token**. It is kept in VS Code's encrypted secret storage.
3. Run **Kafka Nexus: Open Dashboard**.

## Security

The dashboard runs in a sandboxed webview with no network access. Requests go through the extension host, which only allows the daemon's documented API. The API token stays in the host and is never sent to the webview. Closing the tab stops every live Kafka tail. Details: [VS Code extension docs](https://github.com/kafkanexus/kafka-nexus/blob/main/docs/vscode.md).
