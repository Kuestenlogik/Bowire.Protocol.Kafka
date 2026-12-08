# Bowire.Protocol.Kafka

[![CI](https://img.shields.io/github/actions/workflow/status/Kuestenlogik/Bowire.Protocol.Kafka/ci.yml?branch=main&label=CI)](https://github.com/Kuestenlogik/Bowire.Protocol.Kafka/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Kuestenlogik/Bowire.Protocol.Kafka/branch/main/graph/badge.svg)](https://codecov.io/gh/Kuestenlogik/Bowire.Protocol.Kafka)
[![NuGet](https://img.shields.io/nuget/v/Kuestenlogik.Bowire.Protocol.Kafka)](https://www.nuget.org/packages/Kuestenlogik.Bowire.Protocol.Kafka)
[![License](https://img.shields.io/github/license/Kuestenlogik/Bowire.Protocol.Kafka)](https://github.com/Kuestenlogik/Bowire.Protocol.Kafka/blob/main/LICENSE)
[![Bowire](https://img.shields.io/badge/Bowire-%E2%89%A5%202.2.1%2C%20%3C%203.0-006B9F)](https://github.com/Kuestenlogik/Bowire/blob/main/docs/architecture/compatibility.md)

Apache Kafka protocol plugin for the [Bowire](https://github.com/Kuestenlogik/Bowire) workbench. Browse topics, consume live traffic, produce test messages, and replay recorded Kafka streams through the Bowire mock server. Built on [Confluent.Kafka](https://github.com/confluentinc/confluent-kafka-dotnet).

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

| Method | Kind | Description |
|--------|------|-------------|
| `consume` | ServerStreaming | Subscribe with a throwaway group id (`bowire-<hex>`), yield one envelope per message. Each partition starts at its high watermark taken when the consumer is assigned it, so the stream holds every message produced after that, and none from before. |
| `produce` | Unary | Publish one message; optional `key` and `partition` via metadata; typed through the Schema Registry where the topic has a schema. |

A synthetic `Cluster` service surfaces broker / topic counts so the sidebar shows "what's there" even before you pick a topic. Internal topics (`__consumer_offsets`, `_schemas`, `_confluent*`) are hidden unless the workbench's internal-services toggle is on.

A flow step that expects a frame on `consume` subscribes through Bowire's `IBowireStreamSubscriber`: the subscribe returns once the consumer has its partitions, so a message the next step produces is never missed.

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
  "encoding": "avro",
  "bytes": 23
}
```

`key` / `value` are the UTF-8 decode when the bytes map cleanly; `null` for binary payloads. `keyBase64` / `valueBase64` are always present so the workbench can hex-dump arbitrary payloads (Avro, Protobuf, MessagePack, …). The `encoding` field is always present (nullable) — it's set when the body was decoded through the schema registry, otherwise `null`.

When the URL carries `?schema-registry=…` and the message body is framed in the Confluent wire format (`0x00` magic byte + 4-byte big-endian schema id + payload), the plugin decodes it on the fly and the `value` field carries the JSON projection:

| Confluent schema type | Decoded | `encoding` tag |
|-----------------------|---------|----------------|
| Avro                  | Yes     | `"avro"`       |
| JSON Schema           | Yes (the body is the JSON) | `"json"` |
| Protobuf              | Yes (the message the indexes name, with its references; proto3 JSON names, enums by name, well-known types in their JSON form) | `"protobuf"` |

Plain UTF-8 / opaque binary stays in the original fallback path — the registry isn't consulted unless the framing prefix is present.

## Security

Two markers feed the Kafka security knobs from Bowire's environment auth helpers:

| Marker | Source | Effect |
|--------|--------|--------|
| `__bowireMtls__` | shared `mtls` auth helper across REST / gRPC / WebSocket / SignalR / Kafka | `SecurityProtocol = Ssl`, `SslCertificatePem` / `SslKeyPem` / `SslCaPem` populated from PEM strings (no temp files), optional `SslKeyPassword`. `allowSelfSigned` flips `EnableSslCertificateVerification = false`. |
| `__bowireKafkaSasl__` | Kafka-specific JSON `{ mechanism, username, password }`. Mechanism strings are uppercase with dashes: `"PLAIN"`, `"SCRAM-SHA-256"`, `"SCRAM-SHA-512"`, `"OAUTHBEARER"` (matches the Confluent canonical form). | Maps to `SaslMechanism.Plain` / `ScramSha256` / `ScramSha512` / `OAuthBearer`. Combined with `__bowireMtls__` → `SecurityProtocol = SaslSsl`; alone → `SaslPlaintext`. |

Both markers are stripped from the metadata dict before it's forwarded as Kafka message headers, so secrets never reach the wire.

## Produce

The `produce` method publishes a single message taken from the first invocation payload:

| Metadata key | Purpose |
|--------------|---------|
| `key` | Message key: UTF-8 text, or encoded with the `<topic>-key` subject's schema |
| `partition` | Target partition number (optional — round-robins when absent) |

With `?schema-registry=…` on the URL, a topic whose `<topic>-value` subject has a schema is produced to typed (#92):

- **The form** has the schema's fields. An Avro record or a JSON Schema object gives one field per field or property, with nested records, enums, arrays and maps. A Protobuf schema gives the fields of its file's first message, with nested messages, enums, repeated fields and maps; a `Timestamp` or `Duration` is entered as text, a wrapper as its bare value. Any other top-level schema gives one field, `value`.
- **The value** is the JSON the form sends. It is encoded with the subject's latest schema and goes out in the registry's wire format: `0x00`, the schema id as four big-endian bytes, then the Avro binary, the compact JSON, or the Protobuf message indexes and binary. A Protobuf schema's references (other subjects it imports) are resolved through the registry. Logical types take readable text, e.g. `"19.95"` for a decimal or `"2026-12-08T13:45:00Z"` for a timestamp. Bytes and fixed take base64. A union takes a value of one of its branches, or `{"string": "x"}` to name the branch.
- **The key** is encoded with the `<topic>-key` subject's schema when there is one. `42` reads as JSON first, `order-7` as a string.
- **The result** adds `encoding` (`"avro"`, `"json"` or `"protobuf"`) and `schemaId`.

A value that does not fit the schema is refused before anything is sent, and the error names the field (`$.id: expected a 64-bit integer, got "seven".`). So is a value when the registry does not answer: consumers that expect a schema would break on untyped bytes. A topic without a subject still takes its value and key as UTF-8 text.

## Mock replay

`KafkaMockEmitter` plugs into Bowire's mock server via `IBowireMockEmitter`. Recordings tagged `protocol: "kafka"` get re-published at the original cadence:

| Metadata key (first step) | Purpose | Default |
|---------------------------|---------|---------|
| `bootstrap` (or `bootstrap-servers`) | Broker CSV | `localhost:9092` |
| Per-step `key` / `partition` | Same knobs as the live produce path | — |

Payload source: `responseBinary` (base64) is preferred so Avro / Protobuf round-trips byte-for-byte; text-only recordings fall back to UTF-8 encoding of `body`.

## Install

```
dotnet tool install -g Kuestenlogik.Bowire.Tool
bowire plugin install Kuestenlogik.Bowire.Protocol.Kafka
```

Then start the workbench and enter a Kafka broker URL in the sidebar.

## Sample

A runnable end-to-end sample lives under [`samples/Kuestenlogik.Bowire.Protocol.Kafka.Sample`](samples/Kuestenlogik.Bowire.Protocol.Kafka.Sample) — a single-node Kafka cluster (Docker Compose) plus an ASP.NET Core host that publishes harbour-domain port-call and berth-status events on two topics, so the live consume stream is never quiet.

```bash
cd samples/Kuestenlogik.Bowire.Protocol.Kafka.Sample
docker compose up -d
dotnet run --project .
```

Then open <http://localhost:5080/bowire>, pick the **Kafka** tab, point it at `kafka://localhost:9092`, and stream `harbor.port-calls → consume`.

## Tests

The unit-test suite is hermetic and runs anywhere `dotnet test` does:

```
dotnet test --filter "Category!=Docker"
```

Real-broker round-trips (`KafkaRoundTripE2ETests`, `KafkaSchemaRegistryE2ETests`) sit behind the `Docker` xUnit trait. They use Testcontainers to spin up Confluent Kafka 7.7 (KRaft mode, no Zookeeper) and Schema Registry 7.7 in a shared bridge network, then drive the plugin against the live processes:

```
docker info       # confirm Docker Desktop / engine is reachable
dotnet test       # all tests, Docker ones included
```

## Relationship to `Bowire.Protocol.Surgewave`

This plugin is the generic Kafka baseline, usable against any cluster: it speaks the Confluent Schema Registry where one is given and plain bytes where not. The [`Bowire.Protocol.Surgewave`](https://github.com/Kuestenlogik/Bowire.Protocol.Surgewave) plugin layers Surgewave-specific conventions (schema-registry URL resolution, typed payload decoders, Surgewave topic-naming awareness) on top for users inside the Surgewave ecosystem. Run either alone or install both side by side — each registers under its own protocol id (`kafka` vs `surgewave`).
