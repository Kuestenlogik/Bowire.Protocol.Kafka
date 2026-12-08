// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Buffers.Binary;
using System.Text;
using System.Text.Json;
using Avro.Generic;
using Avro.IO;
using Confluent.SchemaRegistry;
using Kuestenlogik.Bowire.Protocol.Kafka;

namespace Kuestenlogik.Bowire.Protocol.Kafka.Tests;

/// <summary>
/// #92: the produce form a subject's schema gives, and the bytes the form's
/// JSON is encoded to. A value encodes and decodes back to the same JSON.
/// </summary>
public class KafkaTypedProduceTests
{
    private const string ShipmentSchema = """
        {
          "type": "record", "name": "Shipment", "namespace": "harbor",
          "fields": [
            { "name": "id",       "type": "long" },
            { "name": "vessel",   "type": "string", "doc": "Vessel name" },
            { "name": "status",   "type": { "type": "enum", "name": "Status", "symbols": ["Scheduled", "Docked", "Left"] } },
            { "name": "weight",   "type": { "type": "bytes", "logicalType": "decimal", "precision": 9, "scale": 2 } },
            { "name": "eta",      "type": ["null", { "type": "long", "logicalType": "timestamp-millis" }], "default": null },
            { "name": "berth",    "type": { "type": "record", "name": "Berth", "fields": [ { "name": "dock", "type": "int" } ] } },
            { "name": "tags",     "type": { "type": "array", "items": "string" }, "default": [] },
            { "name": "counts",   "type": { "type": "map", "values": "int" }, "default": {} }
          ]
        }
        """;

    private static RegisteredSchema Registered(string schema, SchemaType type, int id = 7) =>
        new("shipments-value", 1, id, schema, type, []);

    private static GenericRecord DecodeAvro(byte[] framed, string schemaJson)
    {
        Assert.Equal(0x00, framed[0]);
        var schema = Avro.Schema.Parse(schemaJson);
        using var body = new MemoryStream(framed, 5, framed.Length - 5);
        return (GenericRecord)new GenericDatumReader<object>(schema, schema).Read(null!, new BinaryDecoder(body));
    }

    [Fact]
    public void Avro_Record_Describes_Its_Fields()
    {
        var form = KafkaTypedValue.Describe(Registered(ShipmentSchema, SchemaType.Avro))!;

        Assert.Equal("harbor.Shipment", form.FullName);
        var byName = form.Fields.ToDictionary(f => f.Name);
        Assert.Equal("int64", byName["id"].Type);
        Assert.True(byName["id"].Required);
        Assert.Equal("Vessel name", byName["vessel"].Description);
        Assert.Equal("enum", byName["status"].Type);
        Assert.Equal(["Scheduled", "Docked", "Left"], byName["status"].EnumValues!.Select(e => e.Name));
        Assert.Equal("string", byName["weight"].Type);
        Assert.False(byName["eta"].Required);
        Assert.Equal("message", byName["berth"].Type);
        Assert.Equal("dock", Assert.Single(byName["berth"].MessageType!.Fields).Name);
        Assert.True(byName["tags"].IsRepeated);
        Assert.False(byName["tags"].Required);
        Assert.True(byName["counts"].IsMap);
    }

    [Fact]
    public void Avro_Record_Encodes_In_The_Wire_Format_And_Decodes_Back()
    {
        var json = """
            { "id": 42, "vessel": "Ada", "status": "Docked", "weight": "1234.50",
              "eta": "2026-12-08T13:45:00Z", "berth": { "dock": 3 }, "tags": ["reefer"] }
            """;

        var framed = KafkaTypedValue.Encode(Registered(ShipmentSchema, SchemaType.Avro, id: 0x01020304), json);

        Assert.Equal(0x01020304, BinaryPrimitives.ReadInt32BigEndian(framed.AsSpan(1, 4)));
        var record = DecodeAvro(framed, ShipmentSchema);
        Assert.Equal(42L, record["id"]);
        Assert.Equal("Ada", record["vessel"]);
        Assert.Equal("Docked", ((GenericEnum)record["status"]).Value);
        Assert.Equal("1234.50", AvroValueToJson.FormatDecimal((Avro.AvroDecimal)record["weight"]));
        Assert.Equal(new DateTime(2026, 12, 8, 13, 45, 0, DateTimeKind.Utc), record["eta"]);
        Assert.Equal(3, ((GenericRecord)record["berth"])["dock"]);
        Assert.Equal(["reefer"], ((object[])record["tags"]).Cast<string>());
        Assert.Empty((IDictionary<string, object>)record["counts"]);
    }

    [Fact]
    public void Avro_Reports_The_Field_That_Does_Not_Fit()
    {
        var registered = Registered(ShipmentSchema, SchemaType.Avro);

        var missing = Assert.Throws<FormatException>(() => KafkaTypedValue.Encode(registered, """{ "id": 1 }"""));
        Assert.Contains("$.vessel", missing.Message, StringComparison.Ordinal);

        var wrongEnum = Assert.Throws<FormatException>(() => KafkaTypedValue.Encode(registered,
            """{ "id": 1, "vessel": "A", "status": "Sunk", "weight": "1", "berth": { "dock": 1 } }"""));
        Assert.Contains("$.status", wrongEnum.Message, StringComparison.Ordinal);

        var tooPrecise = Assert.Throws<FormatException>(() => KafkaTypedValue.Encode(registered,
            """{ "id": 1, "vessel": "A", "status": "Left", "weight": "1.005", "berth": { "dock": 1 } }"""));
        Assert.Contains("2 decimal places", tooPrecise.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Avro_Union_Takes_A_Plain_Value_Or_A_Named_Branch()
    {
        const string schema = """
            { "type": "record", "name": "R", "fields": [ { "name": "v", "type": ["null", "int", "string"] } ] }
            """;
        var registered = Registered(schema, SchemaType.Avro);

        Assert.Equal(5, DecodeAvro(KafkaTypedValue.Encode(registered, """{ "v": 5 }"""), schema)["v"]);
        Assert.Equal("x", DecodeAvro(KafkaTypedValue.Encode(registered, """{ "v": "x" }"""), schema)["v"]);
        Assert.Equal("5", DecodeAvro(KafkaTypedValue.Encode(registered, """{ "v": { "string": "5" } }"""), schema)["v"]);
        Assert.Null(DecodeAvro(KafkaTypedValue.Encode(registered, """{ "v": null }"""), schema)["v"]);
    }

    [Fact]
    public void Avro_Primitive_Schema_Is_One_Value_Field()
    {
        var registered = Registered("\"string\"", SchemaType.Avro);

        Assert.Equal("value", Assert.Single(KafkaTypedValue.Describe(registered)!.Fields).Name);
        var framed = KafkaTypedValue.Encode(registered, """{ "value": "order-7" }""");
        Assert.Equal("order-7", new GenericDatumReader<object>(Avro.Schema.Parse("\"string\""), Avro.Schema.Parse("\"string\""))
            .Read(null!, new BinaryDecoder(new MemoryStream(framed, 5, framed.Length - 5))));
    }

    [Fact]
    public void Json_Schema_Describes_Properties_And_Frames_The_Json()
    {
        const string schema = """
            { "type": "object", "title": "Order", "required": ["id"],
              "properties": {
                "id": { "type": "integer" },
                "total": { "type": "number", "description": "Gross" },
                "state": { "type": "string", "enum": ["open", "paid"] },
                "lines": { "type": "array", "items": { "type": "object", "properties": { "sku": { "type": "string" } } } }
              } }
            """;
        var registered = Registered(schema, SchemaType.Json, id: 9);

        var form = KafkaTypedValue.Describe(registered)!;
        var byName = form.Fields.ToDictionary(f => f.Name);
        Assert.Equal("int64", byName["id"].Type);
        Assert.True(byName["id"].Required);
        Assert.Equal("Gross", byName["total"].Description);
        Assert.Equal("enum", byName["state"].Type);
        Assert.True(byName["lines"].IsRepeated);
        Assert.Equal("sku", Assert.Single(byName["lines"].MessageType!.Fields).Name);

        var framed = KafkaTypedValue.Encode(registered, "{ \"id\": 1,\n \"state\": \"paid\" }");
        Assert.Equal(9, BinaryPrimitives.ReadInt32BigEndian(framed.AsSpan(1, 4)));
        Assert.Equal("""{"id":1,"state":"paid"}""", Encoding.UTF8.GetString(framed, 5, framed.Length - 5));
    }

    [Fact]
    public void Protobuf_Is_Refused_With_A_Reason()
    {
        var registered = Registered("syntax = \"proto3\"; message M { int32 a = 1; }", SchemaType.Protobuf);

        Assert.Null(KafkaTypedValue.Describe(registered));
        var ex = Assert.Throws<NotSupportedException>(() => KafkaTypedValue.Encode(registered, "{}"));
        Assert.Contains("Protobuf", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Encoded_Avro_Reads_Back_As_The_Json_Consume_Shows()
    {
        const string schema = """
            { "type": "record", "name": "P", "fields": [ { "name": "n", "type": "string" }, { "name": "x", "type": "double" } ] }
            """;
        var framed = KafkaTypedValue.Encode(Registered(schema, SchemaType.Avro), """{ "n": "Ada", "x": 1.5 }""");

        using var doc = JsonDocument.Parse(AvroValueToJson.Serialize(DecodeAvro(framed, schema)));
        Assert.Equal("Ada", doc.RootElement.GetProperty("n").GetString());
        Assert.Equal(1.5, doc.RootElement.GetProperty("x").GetDouble());
    }
}
