// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Confluent.Kafka.SyncOverAsync;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using Timestamp = Google.Protobuf.WellKnownTypes.Timestamp;
using Kuestenlogik.Bowire.Protocol.Kafka;
using Kuestenlogik.Bowire.Protocol.Kafka.Tests.Harbor;

namespace Kuestenlogik.Bowire.Protocol.Kafka.Tests;

/// <summary>
/// #108 against real Confluent components: Confluent's own Protobuf
/// serializer registers the subject (with its references, a file of its own
/// and <c>google/protobuf/timestamp.proto</c>) and produces; the plugin
/// describes the form, consumes and decodes. The plugin produces from JSON,
/// and Confluent's deserializer reads it back as the generated type.
/// </summary>
[Trait("Category", "Docker")]
public class KafkaProtobufE2ETests : IClassFixture<KafkaWithSchemaRegistryFixture>
{
    private readonly KafkaWithSchemaRegistryFixture _fx;

    public KafkaProtobufE2ETests(KafkaWithSchemaRegistryFixture fx) => _fx = fx;

    private string ServerUrl =>
        $"kafka://{_fx.BootstrapServers}?schema-registry={Uri.EscapeDataString(_fx.SchemaRegistryUrl)}";

    private static PortCall Aurora() => new()
    {
        ShipId = 140,
        Status = PortCall.Types.Status.Arrived,
        Eta = Timestamp.FromDateTimeOffset(new DateTimeOffset(2026, 12, 8, 10, 0, 0, TimeSpan.Zero)),
        Ship = new Ship { Name = "Aurora", Draught = 7.5 },
        Tags = { "reefer" },
        Cargo = { ["containers"] = 12 },
    };

    [Fact]
    public async Task A_Message_Confluent_Produced_Is_Described_And_Decoded()
    {
        const string topic = "bowire-sr-protobuf-in";
        await CreateTopicAsync(topic);
        var ct = TestContext.Current.CancellationToken;
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        cts.CancelAfter(TimeSpan.FromSeconds(60));

        // Confluent registers the subject on its first produce.
        await ProduceWithConfluentAsync(topic, new PortCall { ShipId = 1 }, cts.Token);

        var protocol = new BowireKafkaProtocol();
        var services = await protocol.DiscoverAsync(ServerUrl, showInternalServices: false, cts.Token);
        var produce = services.Single(s => s.Name == topic).Methods.Single(m => m.Name == BowireKafkaProtocol.ProduceMethodName);
        Assert.Equal(["shipId", "status", "eta", "ship", "tags", "cargo"], produce.InputType.Fields.Select(f => f.Name));

        await using var subscription = await protocol.SubscribeAsync(
            ServerUrl, topic, BowireKafkaProtocol.ConsumeMethodName, ["{}"], metadata: null, cts.Token);
        // The subscription has taken hold (#106): what is produced now is read.
        await ProduceWithConfluentAsync(topic, Aurora(), cts.Token);
        string? frame = null;
        await foreach (var f in subscription.ReadFramesAsync(cts.Token))
        {
            frame = f;
            break;
        }

        using var envelope = JsonDocument.Parse(frame!);
        Assert.Equal("protobuf", envelope.RootElement.GetProperty("encoding").GetString());
        using var value = JsonDocument.Parse(envelope.RootElement.GetProperty("value").GetString()!);
        Assert.Equal(140, value.RootElement.GetProperty("shipId").GetInt64());
        Assert.Equal("ARRIVED", value.RootElement.GetProperty("status").GetString());
        Assert.Equal("2026-12-08T10:00:00Z", value.RootElement.GetProperty("eta").GetString());
        Assert.Equal("Aurora", value.RootElement.GetProperty("ship").GetProperty("name").GetString());
        Assert.Equal(12, value.RootElement.GetProperty("cargo").GetProperty("containers").GetInt32());
    }

    [Fact]
    public async Task A_Message_The_Plugin_Produced_Is_Read_By_Confluents_Deserializer()
    {
        const string topic = "bowire-sr-protobuf-out";
        await CreateTopicAsync(topic);
        var ct = TestContext.Current.CancellationToken;
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        cts.CancelAfter(TimeSpan.FromSeconds(60));
        await ProduceWithConfluentAsync(topic, new PortCall { ShipId = 1 }, cts.Token);

        var result = await new BowireKafkaProtocol().InvokeAsync(
            ServerUrl, topic, BowireKafkaProtocol.ProduceMethodName,
            ["""
             { "shipId": "140", "status": "ARRIVED", "eta": "2026-12-08T10:00:00Z",
               "ship": { "name": "Aurora", "draught": 7.5 }, "tags": ["reefer"], "cargo": { "containers": 12 } }
             """],
            showInternalServices: false, metadata: null, cts.Token);
        Assert.Equal("OK", result.Status);
        using (var produced = JsonDocument.Parse(result.Response!))
            Assert.Equal("protobuf", produced.RootElement.GetProperty("encoding").GetString());

        using var registry = new CachedSchemaRegistryClient(new SchemaRegistryConfig { Url = _fx.SchemaRegistryUrl });
        using var consumer = new ConsumerBuilder<Ignore, PortCall>(new ConsumerConfig
            {
                BootstrapServers = _fx.BootstrapServers,
                GroupId = "bowire-protobuf-e2e-" + Guid.NewGuid().ToString("N"),
                AutoOffsetReset = AutoOffsetReset.Earliest,
            })
            .SetValueDeserializer(new ProtobufDeserializer<PortCall>().AsSyncOverAsync())
            .Build();
        consumer.Subscribe(topic);
        var first = consumer.Consume(cts.Token);
        Assert.Equal(1, first.Message.Value.ShipId);
        var second = consumer.Consume(cts.Token);
        consumer.Close();

        Assert.Equal(Aurora(), second.Message.Value);
    }

    [Fact]
    public async Task A_Value_That_Does_Not_Fit_Is_Refused_With_Its_Path()
    {
        const string topic = "bowire-sr-protobuf-refused";
        await CreateTopicAsync(topic);
        var ct = TestContext.Current.CancellationToken;
        await ProduceWithConfluentAsync(topic, new PortCall { ShipId = 1 }, ct);

        var result = await new BowireKafkaProtocol().InvokeAsync(
            ServerUrl, topic, BowireKafkaProtocol.ProduceMethodName,
            ["""{ "status": "SUNK" }"""], showInternalServices: false, metadata: null, ct);

        Assert.StartsWith("Error:", result.Status, StringComparison.Ordinal);
        Assert.Contains("$.status", result.Status, StringComparison.Ordinal);
    }

    private async Task ProduceWithConfluentAsync(string topic, PortCall value, CancellationToken ct)
    {
        using var registry = new CachedSchemaRegistryClient(new SchemaRegistryConfig { Url = _fx.SchemaRegistryUrl });
        using var producer = new ProducerBuilder<Null, PortCall>(new ProducerConfig { BootstrapServers = _fx.BootstrapServers })
            .SetValueSerializer(new ProtobufSerializer<PortCall>(registry))
            .Build();
        await producer.ProduceAsync(topic, new Message<Null, PortCall> { Value = value }, ct);
    }

    private async Task CreateTopicAsync(string topic)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = _fx.BootstrapServers }).Build();
        try
        {
            await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = 1, ReplicationFactor = 1 }]);
        }
        catch (CreateTopicsException ex) when (ex.Results.All(r => r.Error.Code == ErrorCode.TopicAlreadyExists))
        {
            // Idempotent; tests in the same fixture share the broker.
        }
    }
}
