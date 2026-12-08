// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Kuestenlogik.Bowire;
using Kuestenlogik.Bowire.Models;
using Kuestenlogik.Bowire.Plugins;

namespace Kuestenlogik.Bowire.Protocol.Kafka;

/// <summary>
/// Bowire protocol plugin for Apache Kafka. Given a broker URL
/// (<c>kafka://host:port[,host2:port2,...]</c>) the plugin enumerates
/// topics via the Admin API, surfaces each topic as a Bowire service
/// with two methods (<c>consume</c> streaming, <c>produce</c> unary),
/// and decodes every consumed message into a JSON envelope so the
/// workbench can render it alongside every other streaming protocol.
/// </summary>
/// <remarks>
/// <para>
/// Discovery: a short-lived <see cref="IAdminClient"/> queries broker
/// metadata. Internal topics (<c>__consumer_offsets</c>, schema
/// registry topics) are filtered out unless <c>showInternalServices</c>
/// is on, matching the other plugins' semantics.
/// </para>
/// <para>
/// Consume: opens a consumer with a generated group id
/// (<c>&lt;consumerGroupPrefix&gt;-&lt;guid&gt;</c>, <c>bowire-</c> by
/// default), subscribes to the topic, and yields
/// a JSON envelope per message. The envelope carries
/// <c>topic</c>, <c>partition</c>, <c>offset</c>, <c>timestamp</c>,
/// <c>key</c> / <c>keyBase64</c>, <c>value</c> / <c>valueBase64</c>,
/// and <c>bytes</c>. Text fields round-trip via UTF-8 when the payload
/// decodes cleanly; otherwise they fall back to base64.
/// </para>
/// <para>
/// Produce: single <see cref="IProducer{TKey,TValue}"/> instance per
/// invoke, publishes one message taken from the first <c>jsonMessages</c>
/// entry. Metadata keys <c>key</c> and <c>partition</c> tune the message
/// coordinates.
/// </para>
/// </remarks>
public sealed class BowireKafkaProtocol : IBowireProtocol, IBowireStreamSubscriber
{
    /// <summary>Method name of the streaming consume operation.</summary>
    public const string ConsumeMethodName = "consume";

    /// <summary>Method name of the unary produce operation.</summary>
    public const string ProduceMethodName = "produce";

    /// <summary>Synthetic service for the broker itself (metadata / cluster info).</summary>
    public const string ClusterServiceName = "Cluster";

    /// <inheritdoc />
    public string Name => "Kafka";

    /// <inheritdoc />
    public string Id => "kafka";

    /// <inheritdoc />
    // Three horizontal "topic" bars + partition dots, muted blue —
    // mirrors Confluent's visual idiom without using their logo.
    public string IconSvg => """<svg viewBox="0 0 24 24" fill="none" stroke="#60a5fa" stroke-width="1.5" width="16" height="16" aria-hidden="true"><path d="M4 6h12"/><path d="M4 12h16"/><path d="M4 18h10"/><circle cx="19" cy="6" r="1.2" fill="#60a5fa"/><circle cx="22" cy="12" r="1.2" fill="#60a5fa"/><circle cx="17" cy="18" r="1.2" fill="#60a5fa"/></svg>""";

    /// <inheritdoc />
    public IReadOnlyList<BowirePluginSetting> Settings =>
    [
        new("discoveryTimeoutSeconds", "Discovery timeout",
            "Max seconds to wait on broker metadata during discovery",
            "number", 5),
        new("consumerGroupPrefix", "Consumer-group prefix",
            "Prefix used when generating a throwaway group id for streaming consume",
            "string", "bowire"),
    ];

    /// <summary>
    /// Resolved in <see cref="Initialize"/>; null when the host registered
    /// none, which is the CLI's case and every host before
    /// Kuestenlogik/Bowire#640.
    /// </summary>
    private IBowirePluginSettings? _settings;

    /// <inheritdoc />
    public void Initialize(IServiceProvider? serviceProvider)
        => _settings = serviceProvider?.GetService(typeof(IBowirePluginSettings)) as IBowirePluginSettings;

    /// <summary>
    /// How long discovery waits on broker metadata, per the workspace's
    /// setting.
    /// </summary>
    /// <remarks>
    /// Declared since the plugin shipped and read by nothing: the value
    /// persisted across reloads, so someone who raised it because a slow
    /// broker kept timing out watched their change stick and concluded the
    /// broker was unreachable. Same gap DIS closed in
    /// Kuestenlogik/Bowire#640.
    /// </remarks>
    internal TimeSpan DiscoveryTimeout()
        => _settings?.GetSeconds(Id, "discoveryTimeoutSeconds", TimeSpan.FromSeconds(5))
            ?? TimeSpan.FromSeconds(5);

    /// <summary>
    /// Prefix for the throwaway consumer group a streaming consume opens.
    /// </summary>
    /// <remarks>
    /// Brokers with ACLs on group ids are the reason this is a setting:
    /// a group prefix the operator was granted is the difference between
    /// a stream and an authorization error.
    /// </remarks>
    internal string ConsumerGroupPrefix()
    {
        var configured = _settings?.GetValue(Id, "consumerGroupPrefix");
        return string.IsNullOrWhiteSpace(configured) ? "bowire" : configured.Trim();
    }

    /// <inheritdoc />
    public async Task<List<BowireServiceInfo>> DiscoverAsync(
        string serverUrl, bool showInternalServices, CancellationToken ct = default)
    {
        var endpoint = KafkaConnection.TryParse(serverUrl);
        if (endpoint is null) return [];

        var discoveryTimeout = DiscoveryTimeout();
        var adminConfig = new AdminClientConfig
        {
            BootstrapServers = endpoint.Value.BootstrapServers,
            // Tied to the same setting: a socket that gives up at five
            // seconds would truncate a metadata wait the operator raised
            // to thirty, and the raised value would look ignored.
            SocketTimeoutMs = (int)discoveryTimeout.TotalMilliseconds,
        };
        // Discovery doesn't carry metadata yet (see InvokeAsync override
        // for the path that does), but the security wiring is set up the
        // same way so the Surgewave/Kafka roadmap migration can drop a
        // metadata-aware Discover overload in without re-plumbing.

        using var admin = new AdminClientBuilder(adminConfig).Build();

        Confluent.Kafka.Metadata metadata;
        try
        {
            // Explicitly pass the cancellation token's deadline as a
            // TimeSpan — librdkafka's GetMetadata is synchronous and
            // ignores the token directly, but its timeout parameter
            // keeps us responsive.
            metadata = admin.GetMetadata(discoveryTimeout);
        }
        catch (KafkaException)
        {
            // Broker unreachable / connection refused — not an error
            // for discovery, just means there's nothing here.
            return [];
        }

        // Pull schemas eagerly during discovery so the sidebar surfaces
        // "topic X has Avro schema Y" without a per-message round-trip.
        // Failure here is non-fatal — schemaless topics keep working.
        KafkaSchemaRegistry? registry = null;
        Dictionary<string, TopicSchemas> schemaSummaries = new(StringComparer.Ordinal);
        if (endpoint.Value.SchemaRegistryUrl is { Length: > 0 } srUrl)
        {
            try
            {
                registry = new KafkaSchemaRegistry(srUrl);
                foreach (var topic in metadata.Topics)
                {
                    if (!showInternalServices && IsInternalTopic(topic.Topic)) continue;
                    var keySchema = await registry.TryGetLatestAsync(topic.Topic + "-key").ConfigureAwait(false);
                    var valueSchema = await registry.TryGetLatestAsync(topic.Topic + "-value").ConfigureAwait(false);
                    schemaSummaries[topic.Topic] = new TopicSchemas(keySchema, valueSchema)
                    {
                        // #108: a Protobuf value's form, built with the files it imports.
                        ValueProtobuf = await DescribableProtobufFileAsync(registry, valueSchema).ConfigureAwait(false),
                    };
                }
            }
            catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException
                                           or Confluent.SchemaRegistry.SchemaRegistryException)
            {
                // Registry unreachable — keep going schemaless.
            }
            finally
            {
                registry?.Dispose();
            }
        }

        var services = new List<BowireServiceInfo>
        {
            BuildClusterService(serverUrl, endpoint.Value, metadata),
        };

        foreach (var topic in metadata.Topics.OrderBy(t => t.Topic, StringComparer.Ordinal))
        {
            if (!showInternalServices && IsInternalTopic(topic.Topic)) continue;
            schemaSummaries.TryGetValue(topic.Topic, out var schema);
            services.Add(BuildTopicService(serverUrl, topic, schema));
        }

        return services;
    }

    /// <inheritdoc />
    public async Task<InvokeResult> InvokeAsync(
        string serverUrl, string service, string method,
        List<string> jsonMessages, bool showInternalServices,
        Dictionary<string, string>? metadata = null, CancellationToken ct = default)
    {
        var endpoint = KafkaConnection.TryParse(serverUrl);
        if (endpoint is null)
        {
            return new InvokeResult(
                null, 0, "Invalid Kafka broker URL.",
                new Dictionary<string, string>());
        }

        if (!string.Equals(method, ProduceMethodName, StringComparison.OrdinalIgnoreCase))
        {
            return new InvokeResult(
                null, 0,
                "Kafka invocation only supports 'produce'. Open the 'consume' stream to observe topic traffic.",
                new Dictionary<string, string>());
        }

        var payload = jsonMessages.FirstOrDefault() ?? "{}";
        var sw = System.Diagnostics.Stopwatch.StartNew();
        var producerConfig = new ProducerConfig
        {
            BootstrapServers = endpoint.Value.BootstrapServers,
            Acks = Acks.Leader,
        };

        // Apply mTLS / SASL knobs from the magic metadata markers; the rest
        // (but key and partition) goes out as record headers (#93).
        var sanitisedMetadata = KafkaSecurityConfig.Apply(producerConfig, metadata);

        var key = sanitisedMetadata?.TryGetValue("key", out var k) == true ? k : null;

        // #92: a subject with a schema types the key and the value; a topic
        // without one takes them as UTF-8 text, as it always has.
        TypedMessage typed;
        try
        {
            typed = await EncodeAsync(endpoint.Value.SchemaRegistryUrl, service, key, payload).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is FormatException or NotSupportedException or InvalidOperationException)
        {
            sw.Stop();
            return new InvokeResult(null, sw.ElapsedMilliseconds, "Error: " + ex.Message, new Dictionary<string, string>());
        }

        using var producer = new ProducerBuilder<byte[]?, byte[]>(producerConfig).Build();
        var message = new Message<byte[]?, byte[]>
        {
            Key = typed.Key,
            Value = typed.Value,
            Headers = KafkaRecordHeaders.FromMetadata(sanitisedMetadata),
        };

        DeliveryResult<byte[]?, byte[]> result;
        try
        {
            if (sanitisedMetadata?.TryGetValue("partition", out var partitionStr) == true &&
                int.TryParse(partitionStr, out var partition))
            {
                var topicPartition = new TopicPartition(service, new Partition(partition));
                result = await producer.ProduceAsync(topicPartition, message, ct);
            }
            else
            {
                result = await producer.ProduceAsync(service, message, ct);
            }
        }
        catch (ProduceException<byte[]?, byte[]> ex)
        {
            sw.Stop();
            return new InvokeResult(
                null, sw.ElapsedMilliseconds,
                "Error: " + ex.Error.Reason,
                new Dictionary<string, string>());
        }
        sw.Stop();

        var responseMeta = new Dictionary<string, string>
        {
            ["topic"] = result.Topic,
            ["partition"] = result.Partition.Value.ToString(System.Globalization.CultureInfo.InvariantCulture),
            ["offset"] = result.Offset.Value.ToString(System.Globalization.CultureInfo.InvariantCulture),
        };
        return new InvokeResult(
            JsonSerializer.Serialize(new
            {
                topic = result.Topic,
                partition = result.Partition.Value,
                offset = result.Offset.Value,
                bytes = message.Value?.Length ?? 0,
                encoding = typed.Encoding,
                schemaId = typed.SchemaId,
            }, s_omitNulls),
            sw.ElapsedMilliseconds,
            "OK",
            responseMeta);
    }

    private static readonly JsonSerializerOptions s_omitNulls = new()
    {
        DefaultIgnoreCondition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull,
    };

    /// <summary>The key and value of a produce, encoded for the topic's subjects.</summary>
    private sealed record TypedMessage(byte[]? Key, byte[] Value, string? Encoding, int? SchemaId);

    /// <summary>The key and value schema of a topic; either may be missing.</summary>
    /// <summary>#108: a Protobuf schema built with its imports; null for any other schema.</summary>
    private static async Task<Google.Protobuf.Reflection.FileDescriptor?> ProtobufFileAsync(
        KafkaSchemaRegistry registry, Confluent.SchemaRegistry.RegisteredSchema? schema) =>
        schema?.SchemaType == Confluent.SchemaRegistry.SchemaType.Protobuf
            ? await registry.ProtobufFileAsync(schema).ConfigureAwait(false)
            : null;

    /// <summary>
    /// For discovery: a schema that does not build leaves its topic without
    /// a form, as an Avro schema that does not parse does; producing to it
    /// says why.
    /// </summary>
    private static async Task<Google.Protobuf.Reflection.FileDescriptor?> DescribableProtobufFileAsync(
        KafkaSchemaRegistry registry, Confluent.SchemaRegistry.RegisteredSchema? schema)
    {
        try
        {
            return await ProtobufFileAsync(registry, schema).ConfigureAwait(false);
        }
        catch (FormatException)
        {
            return null;
        }
    }

    private sealed record TopicSchemas(
        Confluent.SchemaRegistry.RegisteredSchema? Key,
        Confluent.SchemaRegistry.RegisteredSchema? Value)
    {
        /// <summary>The value schema, built, where it is Protobuf (#108).</summary>
        public Google.Protobuf.Reflection.FileDescriptor? ValueProtobuf { get; init; }
    }

    /// <summary>
    /// #92: encode a produce's key and value. Without a registry, or for a
    /// subject without a schema, they go out as UTF-8 text.
    /// </summary>
    private static async Task<TypedMessage> EncodeAsync(string? registryUrl, string topic, string? key, string payload)
    {
        var keyBytes = key is null ? null : Encoding.UTF8.GetBytes(key);
        var valueBytes = Encoding.UTF8.GetBytes(payload);
        if (registryUrl is not { Length: > 0 }) return new TypedMessage(keyBytes, valueBytes, null, null);

        using var registry = new KafkaSchemaRegistry(registryUrl);
        Confluent.SchemaRegistry.RegisteredSchema? keySchema, valueSchema;
        Google.Protobuf.Reflection.FileDescriptor? keyProtobuf, valueProtobuf;
        try
        {
            keySchema = key is null ? null : await registry.TryGetLatestAsync(topic + "-key").ConfigureAwait(false);
            valueSchema = await registry.TryGetLatestAsync(topic + "-value").ConfigureAwait(false);
            // #108: a Protobuf schema, built with the files it imports.
            keyProtobuf = await ProtobufFileAsync(registry, keySchema).ConfigureAwait(false);
            valueProtobuf = await ProtobufFileAsync(registry, valueSchema).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException
                                       or Confluent.SchemaRegistry.SchemaRegistryException)
        {
            // Sending untyped bytes to a topic whose consumers expect a
            // schema would break them; say so instead.
            throw new InvalidOperationException("The Schema Registry at " + registryUrl + " did not answer: " + ex.Message, ex);
        }

        if (keySchema is not null) keyBytes = EncodeKey(keySchema, key!, keyProtobuf);
        if (valueSchema is null) return new TypedMessage(keyBytes, valueBytes, null, null);
        return new TypedMessage(
            keyBytes,
            KafkaTypedValue.Encode(valueSchema, payload, valueProtobuf),
            KafkaTypedValue.EncodingName(valueSchema.SchemaType),
            valueSchema.Id);
    }

    /// <summary>
    /// The key arrives as text: <c>42</c> for an int key, <c>order-7</c> for
    /// a string key. As JSON first, then as a JSON string.
    /// </summary>
    private static byte[] EncodeKey(
        Confluent.SchemaRegistry.RegisteredSchema schema, string key, Google.Protobuf.Reflection.FileDescriptor? protobuf)
    {
        if (IsJson(key))
        {
            try
            {
                return KafkaTypedValue.Encode(schema, key, protobuf);
            }
            catch (FormatException)
            {
                // Not this reading of the key; try it as a string.
            }
        }
        return KafkaTypedValue.Encode(schema, JsonSerializer.Serialize(key), protobuf);
    }

    private static bool IsJson(string text)
    {
        try
        {
            using var _ = JsonDocument.Parse(text);
            return true;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    /// <inheritdoc />
    public async IAsyncEnumerable<string> InvokeStreamAsync(
        string serverUrl, string service, string method,
        List<string> jsonMessages, bool showInternalServices,
        Dictionary<string, string>? metadata = null,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        // The same subscription a flow's stream expectation uses (#106); a
        // consumer that never takes hold, or a call cancelled before it
        // did, ends the stream without frames, as it always has.
        IBowireStreamSubscription? subscription;
        try
        {
            subscription = await SubscribeAsync(serverUrl, service, method, jsonMessages, metadata, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            subscription = null;
        }
        catch (KafkaException)
        {
            subscription = null;
        }
        if (subscription is null) yield break;

        await using (subscription.ConfigureAwait(false))
        {
            var frames = subscription.ReadFramesAsync(ct).WithCancellation(ct).ConfigureAwait(false);
            await using var reader = frames.GetAsyncEnumerator();
            while (true)
            {
                bool more;
                try
                {
                    more = await reader.MoveNextAsync();
                }
                catch (OperationCanceledException)
                {
                    more = false;
                }
                if (!more) yield break;
                yield return reader.Current;
            }
        }
    }

    /// <summary>
    /// #106: <c>consume</c> as a subscription. It returns once the consumer
    /// has its partitions, each starting at its high watermark from that
    /// moment, so every message produced afterwards is in the frames. Other
    /// methods stream nothing.
    /// </summary>
    public async Task<IBowireStreamSubscription> SubscribeAsync(
        string serverUrl, string service, string method,
        List<string> jsonMessages, Dictionary<string, string>? metadata = null,
        CancellationToken ct = default)
    {
        var endpoint = KafkaConnection.TryParse(serverUrl);
        if (endpoint is null || !string.Equals(method, ConsumeMethodName, StringComparison.OrdinalIgnoreCase))
            return NoFrames.Instance;

        var groupId = ConsumerGroupPrefix() + "-" + Guid.NewGuid().ToString("N")[..12];
        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = endpoint.Value.BootstrapServers,
            GroupId = groupId,
            AutoOffsetReset = AutoOffsetReset.Latest,
            EnableAutoCommit = false,
            SocketTimeoutMs = 5_000,
        };
        KafkaSecurityConfig.Apply(consumerConfig, metadata);

        // Optional Schema Registry, held open for the subscription so each
        // schema id costs one HTTP call (the registry client caches).
        var registry = endpoint.Value.SchemaRegistryUrl is { Length: > 0 } srUrl
            ? new KafkaSchemaRegistry(srUrl)
            : null;
        return await KafkaConsumeSubscription.StartAsync(consumerConfig, service, registry, ct).ConfigureAwait(false);
    }

    /// <summary>The subscription of a method that streams nothing.</summary>
    private sealed class NoFrames : IBowireStreamSubscription
    {
        internal static readonly NoFrames Instance = new();

        public async IAsyncEnumerable<string> ReadFramesAsync([EnumeratorCancellation] CancellationToken ct = default)
        {
            await Task.CompletedTask.ConfigureAwait(false);
            yield break;
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public Task<IBowireChannel?> OpenChannelAsync(
        string serverUrl, string service, string method,
        bool showInternalServices, Dictionary<string, string>? metadata = null,
        CancellationToken ct = default)
        => Task.FromResult<IBowireChannel?>(null);

    private static BowireServiceInfo BuildClusterService(
        string serverUrl, KafkaConnection.Endpoint endpoint, Confluent.Kafka.Metadata metadata)
    {
        var description =
            $"Kafka cluster on {endpoint.BootstrapServers}. " +
            $"{metadata.Brokers.Count} broker(s), {metadata.Topics.Count} topic(s).";
        // Cluster service has no methods — it's purely descriptive so
        // the user sees broker count, partition totals, etc. in the
        // sidebar without a no-op method.
        return new BowireServiceInfo(ClusterServiceName, "kafka", [])
        {
            Source = "kafka",
            OriginUrl = serverUrl,
            Description = description,
        };
    }

    private static BowireServiceInfo BuildTopicService(
        string serverUrl, Confluent.Kafka.TopicMetadata topic, TopicSchemas? schemas = null)
    {
        var description = topic.Error.IsError
            ? "Topic '" + topic.Topic + "' — error: " + topic.Error.Reason
            : "Topic '" + topic.Topic + "' with " + topic.Partitions.Count +
              " partition(s).";

        // Schema Registry signal — when discovery resolved a key/value
        // schema, append it to the description so the sidebar surfaces
        // it. Schemaless topics get the same description as before.
        if (schemas?.Key is not null || schemas?.Value is not null)
        {
            description += " key=" + Summary(schemas.Key) + ", value=" + Summary(schemas.Value);
        }

        var methods = new List<BowireMethodInfo>
        {
            BuildConsumeMethod(topic.Topic, description),
            BuildProduceMethod(topic.Topic, schemas),
        };
        return new BowireServiceInfo(topic.Topic, "kafka", methods)
        {
            Source = "kafka",
            OriginUrl = serverUrl,
            Description = description,
        };
    }

    private static BowireMethodInfo BuildConsumeMethod(string topic, string description) =>
        new(
            Name: ConsumeMethodName,
            FullName: $"kafka/{topic}/{ConsumeMethodName}",
            ClientStreaming: false,
            ServerStreaming: true,
            InputType: new BowireMessageInfo("KafkaConsumeRequest", "kafka.ConsumeRequest", []),
            OutputType: BuildConsumeOutput(),
            MethodType: "ServerStreaming")
        {
            Summary = "Consume " + topic,
            Description = description,
        };

    private static string Summary(Confluent.SchemaRegistry.RegisteredSchema? schema) =>
        schema is null ? "—" : schema.SchemaType + " v" + schema.Version;

    private static BowireMethodInfo BuildProduceMethod(string topic, TopicSchemas? schemas = null)
    {
        // #92: the value schema's fields are the form; the key's schema is
        // named in the description, since the key travels as metadata.
        var typedInput = schemas?.Value is { } value ? KafkaTypedValue.Describe(value, schemas.ValueProtobuf) : null;
        var description = "Publish a single message to topic '" + topic +
                          "'. Set message key and target partition via metadata keys 'key' and 'partition'.";
        if (schemas?.Value is { } v)
        {
            description += " The value is encoded with the subject's " + v.SchemaType + " schema (v" + v.Version + ").";
        }
        if (schemas?.Key is { } k)
        {
            description += " The key is encoded with the subject's " + k.SchemaType + " schema (v" + k.Version + ").";
        }
        return new(
            Name: ProduceMethodName,
            FullName: $"kafka/{topic}/{ProduceMethodName}",
            ClientStreaming: false,
            ServerStreaming: false,
            InputType: typedInput ?? BuildProduceInput(),
            OutputType: BuildProduceOutput(),
            MethodType: "Unary")
        {
            Summary = "Produce to " + topic,
            Description = description,
        };
    }

    private static BowireMessageInfo BuildProduceInput() => new(
        "KafkaProduceRequest", "kafka.ProduceRequest",
        [
            new BowireFieldInfo("value", 1, "string", "LABEL_OPTIONAL", false, false, null, null)
            {
                Description = "Message value (UTF-8 text; binary payloads accepted as-is)",
                Required = true,
            },
        ]);

    private static BowireMessageInfo BuildProduceOutput() => new(
        "KafkaProduceResponse", "kafka.ProduceResponse",
        [
            new BowireFieldInfo("topic", 1, "string", "LABEL_OPTIONAL", false, false, null, null),
            new BowireFieldInfo("partition", 2, "int32", "LABEL_OPTIONAL", false, false, null, null),
            new BowireFieldInfo("offset", 3, "int64", "LABEL_OPTIONAL", false, false, null, null),
            new BowireFieldInfo("bytes", 4, "int32", "LABEL_OPTIONAL", false, false, null, null),
            new BowireFieldInfo("encoding", 5, "string", "LABEL_OPTIONAL", false, false, null, null)
            {
                Description = "'avro' or 'json' when the value was encoded with the subject's schema; absent for UTF-8 text.",
            },
            new BowireFieldInfo("schemaId", 6, "int32", "LABEL_OPTIONAL", false, false, null, null),
        ]);

    private static BowireMessageInfo BuildConsumeOutput() => new(
        "KafkaMessage", "kafka.Message",
        [
            new BowireFieldInfo("topic", 1, "string", "LABEL_OPTIONAL", false, false, null, null),
            new BowireFieldInfo("partition", 2, "int32", "LABEL_OPTIONAL", false, false, null, null),
            new BowireFieldInfo("offset", 3, "int64", "LABEL_OPTIONAL", false, false, null, null),
            new BowireFieldInfo("timestamp", 4, "int64", "LABEL_OPTIONAL", false, false, null, null)
            {
                Description = "Unix-ms timestamp of the message (broker-assigned or producer-set).",
            },
            new BowireFieldInfo("key", 5, "string", "LABEL_OPTIONAL", false, false, null, null)
            {
                Description = "UTF-8 decoded key when decodable; null + keyBase64 otherwise.",
            },
            new BowireFieldInfo("keyBase64", 6, "string", "LABEL_OPTIONAL", false, false, null, null),
            new BowireFieldInfo("value", 7, "string", "LABEL_OPTIONAL", false, false, null, null),
            new BowireFieldInfo("valueBase64", 8, "string", "LABEL_OPTIONAL", false, false, null, null),
            new BowireFieldInfo("bytes", 9, "int32", "LABEL_OPTIONAL", false, false, null, null),
        ]);

    /// <summary>
    /// Render a consumed message as a Bowire stream envelope. Keys
    /// and values are surfaced as UTF-8 text whenever they decode
    /// cleanly; binary payloads only populate the base64 field so the
    /// workbench can hex-dump them without guessing at the shape.
    /// </summary>
    internal static string BuildEnvelope(ConsumeResult<byte[]?, byte[]> result)
    {
        return BuildEnvelopeAsync(result, registry: null).GetAwaiter().GetResult();
    }

    /// <summary>
    /// Schema-Registry-aware envelope builder. When <paramref name="registry"/>
    /// is non-null and the message body is framed in the Confluent wire
    /// format (magic byte 0x00 + 4-byte schema id), the value is decoded
    /// to a JSON string + an <c>encoding</c> field tags the schema kind
    /// ("avro" / "json") so the UI can render the originally-typed shape
    /// instead of a base64 blob.
    /// </summary>
    internal static async Task<string> BuildEnvelopeAsync(
        ConsumeResult<byte[]?, byte[]> result,
        KafkaSchemaRegistry? registry)
    {
        var keyBytes = result.Message.Key;
        var valueBytes = result.Message.Value ?? Array.Empty<byte>();
        string? keyText = TryDecodeUtf8(keyBytes);
        string? valueText = TryDecodeUtf8(valueBytes);
        string? encoding = null;

        if (registry is not null)
        {
            var decoded = await registry.TryDecodeAsync(valueBytes).ConfigureAwait(false);
            if (decoded is not null)
            {
                valueText = decoded.Text;
                encoding = decoded.Encoding;
            }
        }

        var envelope = new
        {
            topic = result.Topic,
            partition = result.Partition.Value,
            offset = result.Offset.Value,
            timestamp = result.Message.Timestamp.UnixTimestampMs,
            key = keyText,
            keyBase64 = keyBytes is null ? null : Convert.ToBase64String(keyBytes),
            value = valueText,
            valueBase64 = Convert.ToBase64String(valueBytes),
            bytes = valueBytes.Length,
            encoding,
            // #93 - what a produce sends as headers is shown when consumed.
            headers = KafkaRecordHeaders.ToEnvelope(result.Message.Headers),
        };
        return JsonSerializer.Serialize(envelope);
    }

    /// <summary>
    /// Attempt a strict UTF-8 decode. Returns the string when every
    /// byte maps; null when any byte is invalid (binary payload). Null
    /// inputs (Kafka messages without a key) return null.
    /// </summary>
    internal static string? TryDecodeUtf8(byte[]? bytes)
    {
        if (bytes is null) return null;
        if (bytes.Length == 0) return string.Empty;
        var encoding = new UTF8Encoding(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);
        try
        {
            return encoding.GetString(bytes);
        }
        catch (DecoderFallbackException)
        {
            return null;
        }
    }

    /// <summary>
    /// True for topics Kafka manages internally (consumer offsets,
    /// transaction coordinators, schema-registry backing topics).
    /// Mirrors the convention <c>kafka-topics --list</c>'s
    /// <c>--exclude-internal</c> flag uses.
    /// </summary>
    internal static bool IsInternalTopic(string topic) =>
        topic.StartsWith("__", StringComparison.Ordinal) ||
        topic.StartsWith("_schemas", StringComparison.Ordinal) ||
        topic.StartsWith("_confluent", StringComparison.Ordinal);
}
