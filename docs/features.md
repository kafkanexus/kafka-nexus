# Feature tour

A walkthrough of everything the dashboard does, with the Kafka behaviour that matters explained where it isn't obvious. Screenshots follow your system's light/dark preference.

## Cluster overview

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/overview-dark.png">
  <img alt="Cluster overview: state, brokers, controller, latency, topic and partition counts" src="images/overview-light.png" width="900">
</picture>

- **State**: `Connected`, `Degraded` (brokers fine but the Schema Registry is down) or `Unavailable`.
- **Brokers** with the current **controller** marked, and Kafka's own cluster id.
- **Under-replicated** and **offline** partition counts turn amber/red the moment something is wrong.
- The header shows a realtime indicator. If the connection to the daemon drops, the dashboard says so, marks the cluster status _stale_ rather than presenting old data as current, reconnects automatically and re-subscribes everything.

Multiple clusters? Use the **Cluster** selector in the header; your choice is remembered.

## Topics

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/topics-dark.png">
  <img alt="Topics table with partition count, replication factor and health" src="images/topics-light.png" width="900">
</picture>

Filter by name (press `/` anywhere to jump to the filter), sort any column, show internal topics, and open a topic by clicking it or pressing Enter. Admins also get **New topic** (name, partitions, replication factor, optional `retention.ms`).

### Partitions

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/partitions-dark.png">
  <img alt="Partition table showing leader, replicas, ISR and offsets, with a throughput trend" src="images/partitions-light.png" width="900">
</picture>

For each partition: **leader** (`none` means offline), **replicas**, **ISR** (in-sync replicas; out-of-sync replicas are called out by broker id), earliest and latest offsets, and the retained record count. The trend at the top right is the topic's records/second over the last hour.

## Topic configuration

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/configuration-dark.png">
  <img alt="Topic configuration editor with overrides listed first" src="images/configuration-light.png" width="900">
</picture>

Explicit **topic overrides** are listed first, then every effective setting with where it comes from (topic override, broker default, …).

- **Apply** a single key. Other overrides are **preserved**: Kafka's AlterConfigs API replaces the whole override set, so Kafka Nexus reads the current overrides and sends the merged set.
- **Validate** runs the change on the broker as a dry run without applying it.
- Anything that can delete data (lowering retention, changing `cleanup.policy`, resetting those keys) asks for confirmation first.
- **Reset** on an override row removes it so the broker default applies again.
- After a change the page shows the state the broker actually reports, waiting briefly for a multi-broker cluster to catch up.

Any valid Kafka topic config key works (the field suggests common ones), so new Kafka versions need no update.

## Live messages

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/messages-dark.png">
  <img alt="Live message tail with a decoded JSON value in the detail pane" src="images/messages-light.png" width="900">
</picture>

**Start tailing** streams records over WebSocket. Choose the partition and where to start: the last 100 per partition, only new records, or from the beginning.

- Click a row for the full **key, headers and value**. JSON is pretty-printed; binary is shown as base64; oversized values are truncated (and flagged).
- With a **Schema Registry** configured, Avro, Protobuf and JSON Schema values are **decoded** automatically: the row shows the decoded record and the detail pane has a _Decoded / Raw_ switch. If a value can't be decoded, you see why (missing schema, unsupported references, payload doesn't match) and the raw bytes stay available.
- The view keeps at most 2000 messages (older ones are dropped and counted) and only renders what's on screen, so a hot topic can't bog down your browser. The server pauses the Kafka consumer when you fall behind (real backpressure).
- Tailing uses a **temporary consumer group** and never commits offsets, so it can't affect any real consumer. Stop tailing (or close the tab) and the consumer and its group are removed.
- If the connection drops and resumes, a notice tells you records produced in between are not shown.

## Producing messages

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/produce-dark.png">
  <img alt="Produce form with key, JSON value and headers" src="images/produce-light.png" width="900">
</picture>

Send a test message with an optional key, headers (`name: value` per line) and partition. Choose **binary (base64)** for non-text payloads, or send a **tombstone** (null value) to delete a key on a compacted topic. Sends use `acks=all` and show the partition and offset the record landed at. Delivery is **at-least-once**: if the connection breaks after the broker wrote the record but before the reply arrived, retrying can produce a duplicate. That is fine for test data; use a proper producer (idempotent or transactional) for production traffic. The audit log records that you produced a message, never its contents. Requires the operator role.

## Consumer groups and lag

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/consumer-groups-dark.png">
  <img alt="Consumer group with per-partition lag and a total-lag trend" src="images/consumer-groups-light.png" width="900">
</picture>

Pick a group to see its state, members and partition assignments, and lag per partition: _log end offset − committed offset_. Two Kafka subtleties are handled for you:

- Partitions the group **never committed** are still shown (Kafka's own answer omits them, which hides exactly the lag you care about). They count from the start of the log, an upper bound, and show `—` as committed.
- Lag updates live, and the trend line shows the last hour so you can tell "spiking" from "steadily behind".

## Settings (admin)

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/settings-dark.png">
  <img alt="Topic settings: add partitions, reassign partitions, delete topic" src="images/settings-light.png" width="900">
</picture>

- **Add partitions** (Kafka can only increase the count; it changes how keys map to partitions, so ordering for keyed data is affected).
- **Move a partition** to other brokers by giving its new replica list. Progress appears under _In progress_; data copies in the background.
- **Delete topic** requires typing the topic name. Internal topics can't be deleted.

## Access control lists (admin)

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/acls-dark.png">
  <img alt="ACL list with allow and deny entries and a create form" src="images/acls-light.png" width="900">
</picture>

List, create and delete ACLs (resource type and name, literal or prefixed pattern, principal, host, operation, allow/deny). If the broker has no authorizer configured, the page says so instead of failing.

## Audit log (admin)

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/audit-dark.png">
  <img alt="Audit log of who did what and the outcome" src="images/audit-light.png" width="900">
</picture>

Who did what, to which topic or cluster, and whether it succeeded, failed or was denied. Message contents are never recorded. See [Security](security.md#audit-log).

## Roles and read-only mode

Sign in with a token; the dashboard shows who you are and hides or disables everything your role can't do, with an explanation.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/token-prompt-dark.png">
  <img alt="Token prompt shown when the daemon requires authentication" src="images/token-prompt-light.png" width="480">
</picture>

## Keyboard

| Key                      | Action                                                  |
| ------------------------ | ------------------------------------------------------- |
| `/`                      | Focus the topic filter                                  |
| `g` then `o` / `t` / `c` | Go to Overview / Topics / Consumer groups               |
| `↑` `↓` `Enter`          | Move through and open rows in any table                 |
| `Tab`                    | Everything is reachable; focus rings are always visible |

Tables have captions and sortable-column state for screen readers, status is never conveyed by colour alone, and dark/light themes follow your system (or the toggle in the header).

## In VS Code

The same dashboard runs inside VS Code. See [VS Code extension](vscode.md).
