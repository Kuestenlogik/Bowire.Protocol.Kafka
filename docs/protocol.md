---
title: Kafka
summary: 'The Kafka plugin browses topics, consumes live traffic, produces test messages, and replays recorded streams against any Confluent.Kafka-compatible cluster — including Confluent Schema Registry decode and mTLS / SASL auth.'
---

<!--
  This file is the source of truth for this plugin's page on https://bowire.io.

  Bowire's docs build fetches it into its own docs/protocols/kafka.md and
  links it from the protocols navigation. Bowire keeps the fetched result
  committed so its site still builds when this repository is unreachable —
  that copy is overwritten on every build, so edit this file, never that one.

  The page lives here because the behaviour it describes lives here. While it
  sat in the Bowire repository, a claim and the code making it true could only
  be fixed in two separate commits, and for at least one setting they drifted
  for weeks.
-->

# Kafka

The Kafka plugin browses topics, consumes live traffic, produces test messages, and replays recorded streams against any Confluent.Kafka-compatible cluster. Built on [Confluent.Kafka](https://github.com/confluentinc/confluent-kafka-dotnet).

**Package:** `Kuestenlogik.Bowire.Protocol.Kafka` (sibling repo, not bundled with the CLI)

## Setup

```bash
bowire plugin install Kuestenlogik.Bowire.Protocol.Kafka
```

### Standalone

```bash
bowire --url kafka://broker.example:9092
```

### Embedded

```csharp
app.MapBowire(options =>
{
    options.ServerUrls.Add("kafka://broker.example:9092");
});
```

## URL shapes

```
kafka://broker.example:9092                                   # single broker
kafka://b1:9092,b2:9092,b3:9092                               # bootstrap servers CSV
broker.example:9094                                           # bare host:port also accepted
kafka://broker:9092?schema-registry=http://sr:8081            # with Confluent Schema Registry
kafka://broker:9092?sr=http%3A%2F%2Fsr%3A8081                 # short alias + URL-encoded
```

## Discovery

A short-lived `IAdminClient` queries broker metadata. Every non-internal topic surfaces as a service with two methods:

| Method    | Kind            | Description |
|-----------|-----------------|-------------|
| `consume` | ServerStreaming | Subscribe with a throwaway group id (`<consumerGroupPrefix>-<hex>`), yield one envelope per message |
| `produce` | Unary           | Publish one message; optional `key` and `partition` via metadata; typed through the Schema Registry where the topic has a schema |

A synthetic `Cluster` service surfaces broker / topic counts so the sidebar shows "what's there" even before you pick a topic. Internal topics (`__consumer_offsets`, `_schemas`, `_confluent*`) are hidden unless the workbench's internal-services toggle is on.

### Settings

Both live under Settings → Kafka in the workbench and take effect on the next call.

| Setting | Default | What it does |
|---------|---------|--------------|
| `discoveryTimeoutSeconds` | `5` | How long discovery waits on broker metadata. Also bounds the admin client's socket timeout — a socket that gave up sooner would truncate the wait. |
| `consumerGroupPrefix` | `bowire` | Prefix for the throwaway group id a `consume` opens. Set it to something your broker's group ACLs allow. |

## Consume envelope

Each message arrives as:

```json
{
  "topic": "orders",
  "partition": 0,
  "offset": 1234,
  "timestamp": 1745500800123,
  "key": "order-42",
  "keyBase64": "b3JkZXItNDI=",
  "value": "{\"id\":42,\"total\":19.95}",
  "valueBase64": "eyJpZCI6NDIsInRvdGFsIjoxOS45NX0=",
  "bytes": 23,
  "headers": [{ "key": "trace-id", "value": "abc-123", "valueBase64": "YWJjLTEyMw==" }]
}
```

`key` / `value` are the UTF-8 decode when the bytes map cleanly; `null` for binary payloads. `keyBase64` / `valueBase64` are always present so the workbench can hex-dump arbitrary payloads (Avro, Protobuf, MessagePack, …). `headers` lists the record's headers in order, repeats included, the same way: `value` is the UTF-8 text or `null`, `valueBase64` always holds the bytes; `null` when the record has none.

When the URL carries `?schema-registry=…` and the message body is framed in the Confluent wire format (`0x00` magic byte + 4-byte big-endian schema id + Avro, JSON or Protobuf body), the plugin decodes it on the fly. The `value` field then carries the JSON projection and an additional `encoding` field tags the schema kind (`"avro"`, `"json"`, `"protobuf"`) so the UI can pick the right rendering. A Protobuf body is read as the message its indexes name, with the schema's references resolved through the registry; fields use their proto3 JSON names, enums their value names, and the well-known types their JSON form (`"2026-12-08T10:00:00Z"`). Plain UTF-8 / opaque binary stays in the original fallback path — the registry isn't consulted unless the framing prefix is present.

## Produce

The `produce` method publishes a single message taken from the first invocation payload:

| Metadata key | Purpose |
|--------------|---------|
| `key` | Message key: UTF-8 text, or encoded with the `<topic>-key` subject's schema |
| `partition` | Target partition number (optional — round-robins when absent) |
| *any other key* | Sent as a record header, its value as UTF-8 bytes |

Bowire's own markers (keys starting with `__bowire`, among them the security markers below) are never sent as headers.

With `?schema-registry=…` on the URL, a topic whose `<topic>-value` subject has a schema is produced to typed (#92):

- **The form** has the schema's fields. An Avro record or a JSON Schema object gives one field per field or property, with nested records, enums, arrays and maps. A Protobuf schema gives the fields of its file's first message, with nested messages, enums, repeated fields and maps; a `Timestamp` or `Duration` is entered as text, a wrapper as its bare value. Any other top-level schema gives one field, `value`.
- **The value** is the JSON the form sends. It is encoded with the subject's latest schema and goes out in the registry's wire format: `0x00`, the schema id as four big-endian bytes, then the Avro binary, the compact JSON, or the Protobuf message indexes and binary. A Protobuf schema's references (other subjects it imports) are resolved through the registry, which also parses the schema (`format=serialized`); where a registry cannot, the plugin parses the `.proto` text itself. Logical types take readable text, e.g. `"19.95"` for a decimal or `"2026-12-08T13:45:00Z"` for a timestamp. Bytes and fixed take base64. A union takes a value of one of its branches, or `{"string": "x"}` to name the branch.
- **The key** is encoded with the `<topic>-key` subject's schema when there is one. `42` reads as JSON first, `order-7` as a string.
- **The result** adds `encoding` (`"avro"`, `"json"` or `"protobuf"`) and `schemaId`.

A value that does not fit the schema is refused before anything is sent, and the error names the field (`$.id: expected a 64-bit integer, got "seven".`). So is a value when the registry does not answer: consumers that expect a schema would break on untyped bytes. A topic without a subject still takes its value and key as UTF-8 text.

## Security

Two markers feed the Kafka security knobs from Bowire's environment auth helpers — see [Authentication](../features/authentication.md):

| Marker | Source | Effect |
|--------|--------|--------|
| `__bowireMtls__` | shared mTLS auth helper across REST / gRPC / WebSocket / SignalR / Kafka | `SecurityProtocol = Ssl`, `SslCertificatePem` / `SslKeyPem` / `SslCaPem` populated from PEM strings (no temp files), optional `SslKeyPassword`. `allowSelfSigned` flips `EnableSslCertificateVerification = false`. |
| `__bowireKafkaSasl__` | Kafka-specific JSON `{ mechanism, username, password }` | `SaslMechanism = Plain` / `ScramSha256` / `ScramSha512` / `OAuthBearer`. Combined with `__bowireMtls__` → `SecurityProtocol = SaslSsl`; alone → `SaslPlaintext`. |

Both markers are stripped from the metadata dict before it's forwarded as Kafka message headers, so secrets never reach the wire.

## Mock replay

`KafkaMockEmitter` plugs into Bowire's mock server via `IBowireMockEmitter`. Recordings tagged `protocol: "kafka"` get re-published at the original cadence:

| Metadata key (first step) | Purpose | Default |
|---------------------------|---------|---------|
| `bootstrap` (or `bootstrap-servers`) | Broker CSV | `localhost:9092` |
| Per-step `key` / `partition` | Same knobs as the live produce path | — |

Payload source: `responseBinary` (base64) is preferred so Avro / Protobuf round-trips byte-for-byte; text-only recordings fall back to UTF-8 encoding of `body`.

## E2E tests

The unit-test suite is hermetic and runs anywhere `dotnet test` does. Real-broker round-trips (`KafkaRoundTripE2ETests`, `KafkaSchemaRegistryE2ETests`) sit behind the `Docker` xUnit trait — they use Testcontainers to spin up Confluent Kafka 7.7 (KRaft mode, no Zookeeper) and Schema Registry 7.7 in a shared bridge network, then drive the plugin against the live processes.

```
docker info       # confirm Docker Desktop / engine is reachable
dotnet test       # all tests, Docker ones included
dotnet test --filter "Category!=Docker"   # hermetic only
```

## Relationship to the Surgewave plugin

This plugin is the generic Kafka baseline, usable against any cluster: it speaks the Confluent Schema Registry where one is given and plain bytes where not. The [`Bowire.Protocol.Surgewave`](surgewave.md) plugin layers Surgewave-specific conventions (schema-registry URL resolution, typed payload decoders, Surgewave topic-naming awareness) on top for users inside the Surgewave ecosystem. Run either alone or install both side by side — each registers under its own protocol id (`kafka` vs `surgewave`).

See also: [Surgewave](surgewave.md), [Authentication](../features/authentication.md), [Recording](../features/recording.md).
