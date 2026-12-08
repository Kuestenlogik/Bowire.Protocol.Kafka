// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Buffers.Binary;
using System.Text.Json;
using Confluent.SchemaRegistry;
using Google.Protobuf;
using Kuestenlogik.Bowire.Protocol.Kafka;

namespace Kuestenlogik.Bowire.Protocol.Kafka.Tests;

/// <summary>
/// #108: a Protobuf subject's schema compiled from its text and references,
/// the form it gives, the message indexes of the wire format, and a value
/// that encodes and decodes back to the same JSON.
/// </summary>
public class KafkaProtobufTests
{
    private const string PortCallProto = """
        syntax = "proto3";
        package harbor.v1;

        import "google/protobuf/timestamp.proto";
        import "harbor/ship.proto";

        message PortCall {
          int64 ship_id = 1;
          Status status = 2;
          google.protobuf.Timestamp eta = 3;
          harbor.v1.Ship ship = 4;
          repeated string tags = 5;
          map<string, int32> cargo = 6;
          sint32 berth = 7;
          bytes manifest = 8;
          PortCall previous = 9;

          enum Status {
            SCHEDULED = 0;
            ARRIVED = 1;
            DEPARTED = 2;
          }

          message Pilot {
            string name = 1;
          }
        }

        message Berth {
          int32 number = 1;
        }
        """;

    private const string ShipProto = """
        syntax = "proto3";
        package harbor.v1;
        message Ship {
          string name = 1;
          double draught = 2;
        }
        """;

    private static readonly Dictionary<string, string> s_imports = new() { ["harbor/ship.proto"] = ShipProto };

    private static RegisteredSchema Registered(int id = 7) =>
        new("port-calls-value", 1, id, PortCallProto, SchemaType.Protobuf, []);

    [Fact]
    public void The_Schema_Compiles_With_Its_References_And_The_Well_Known_Types()
    {
        var file = ProtobufSchemaCompiler.Compile(PortCallProto, s_imports);

        Assert.Equal(["PortCall", "Berth"], file.MessageTypes.Select(m => m.Name));
        Assert.Equal("harbor.v1.Ship", file.MessageTypes[0].FindFieldByName("ship").MessageType.FullName);
    }

    [Fact]
    public void A_Schema_That_Does_Not_Compile_Says_Where()
    {
        var missing = Assert.Throws<FormatException>(() => ProtobufSchemaCompiler.Compile(PortCallProto));
        Assert.Contains("harbor/ship.proto", missing.Message, StringComparison.Ordinal);

        var broken = Assert.Throws<FormatException>(() =>
            ProtobufSchemaCompiler.Compile("syntax = \"proto3\";\nmessage M {\n  int32 a = ;\n}"));
        Assert.Contains(":3:", broken.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void The_Form_Is_The_First_Message()
    {
        var form = KafkaTypedValue.Describe(Registered(), ProtobufSchemaCompiler.Compile(PortCallProto, s_imports))!;
        var fields = form.Fields.ToDictionary(f => f.Name);

        Assert.Equal("PortCall", form.Name);
        Assert.Equal(["shipId", "status", "eta", "ship", "tags", "cargo", "berth", "manifest", "previous"], form.Fields.Select(f => f.Name));
        Assert.Equal("int64", fields["shipId"].Type);
        Assert.Equal("enum", fields["status"].Type);
        Assert.Equal(["SCHEDULED", "ARRIVED", "DEPARTED"], fields["status"].EnumValues!.Select(v => v.Name));
        Assert.Equal(("string", "date-time"), (fields["eta"].Type, fields["eta"].SchemaType));
        Assert.Equal(["name", "draught"], fields["ship"].MessageType!.Fields.Select(f => f.Name));
        Assert.True(fields["tags"].IsRepeated);
        Assert.True(fields["cargo"].IsMap);
        Assert.Equal(["key", "value"], fields["cargo"].MessageType!.Fields.Select(f => f.Name));
        Assert.Equal("sint32", fields["berth"].Type);
        Assert.Equal("bytes", fields["manifest"].Type);
        Assert.True(fields["previous"].MessageType!.Truncated);
    }

    [Fact]
    public void A_Descriptor_Builds_With_Its_References_And_The_Well_Known_Types()
    {
        // The registry's format=serialized: a FileDescriptorProto per file,
        // named as the registry likes; the import names come from the references.
        var compiled = ProtobufSchemaCompiler.Compile(PortCallProto, s_imports);
        var main = Google.Protobuf.Reflection.FileDescriptorProto.Parser.ParseFrom(compiled.SerializedData);
        var ship = Google.Protobuf.Reflection.FileDescriptorProto.Parser.ParseFrom(compiled.Dependencies.Single(d => d.Name == "harbor/ship.proto").SerializedData);
        main.Name = "default";
        ship.Name = "default";

        var file = ProtobufSchemaCompiler.Build(main, new Dictionary<string, Google.Protobuf.Reflection.FileDescriptorProto> { ["harbor/ship.proto"] = ship });

        var portCall = file.MessageTypes[0];
        Assert.Equal("harbor.v1.PortCall", portCall.FullName);
        Assert.Equal("google.protobuf.Timestamp", portCall.FindFieldByName("eta").MessageType.FullName);
        Assert.Equal("harbor.v1.Ship", portCall.FindFieldByName("ship").MessageType.FullName);
    }

    [Fact]
    public void A_Descriptor_Missing_An_Import_Does_Not_Build()
    {
        var compiled = ProtobufSchemaCompiler.Compile(PortCallProto, s_imports);
        var main = Google.Protobuf.Reflection.FileDescriptorProto.Parser.ParseFrom(compiled.SerializedData);
        Assert.Throws<FormatException>(() => ProtobufSchemaCompiler.Build(main));
    }

    [Fact]
    public void A_Protobuf_Schema_Without_Its_File_Has_No_Form()
    {
        Assert.Null(KafkaTypedValue.Describe(Registered()));
    }

    [Fact]
    public void A_Value_Is_Framed_With_The_First_Message_Index_And_Decodes_Back()
    {
        const string json = """
            {
              "shipId": "140", "status": "ARRIVED", "eta": "2026-12-08T10:00:00Z",
              "ship": { "name": "Aurora", "draught": 7.5 }, "tags": ["reefer", "dg"],
              "cargo": { "containers": 12 }, "berth": -3, "manifest": "AQID"
            }
            """;
        var framed = KafkaTypedValue.Encode(Registered(id: 0x01020304), json, ProtobufSchemaCompiler.Compile(PortCallProto, s_imports));

        Assert.Equal(0x00, framed[0]);
        Assert.Equal(0x01020304, BinaryPrimitives.ReadInt32BigEndian(framed.AsSpan(1, 4)));
        // [0]: the first message, written as the single byte 0.
        Assert.Equal(0x00, framed[KafkaTypedValue.PrefixLength]);

        var file = ProtobufSchemaCompiler.Compile(PortCallProto, s_imports);
        var (indexes, length) = ProtobufMessageIndexes.Read(framed.AsSpan(KafkaTypedValue.PrefixLength));
        var message = ProtobufMessageIndexes.Resolve(file, indexes);
        using var decoded = JsonDocument.Parse(ProtobufJsonCodec.Decode(framed.AsSpan(KafkaTypedValue.PrefixLength + length), message));
        var root = decoded.RootElement;

        Assert.Equal(140, root.GetProperty("shipId").GetInt64());
        Assert.Equal("ARRIVED", root.GetProperty("status").GetString());
        Assert.Equal("2026-12-08T10:00:00Z", root.GetProperty("eta").GetString());
        Assert.Equal("Aurora", root.GetProperty("ship").GetProperty("name").GetString());
        Assert.Equal(7.5, root.GetProperty("ship").GetProperty("draught").GetDouble());
        Assert.Equal(["reefer", "dg"], root.GetProperty("tags").EnumerateArray().Select(e => e.GetString()));
        Assert.Equal(12, root.GetProperty("cargo").GetProperty("containers").GetInt32());
        Assert.Equal(-3, root.GetProperty("berth").GetInt32());
        Assert.Equal("AQID", root.GetProperty("manifest").GetString());
    }

    [Fact]
    public void A_Proto_Field_Name_Is_Accepted_As_Well_As_The_Json_Name()
    {
        var file = ProtobufSchemaCompiler.Compile(PortCallProto, s_imports);
        Assert.Equal(
            ProtobufJsonCodec.Encode("""{"shipId": 5}""", file.MessageTypes[0]),
            ProtobufJsonCodec.Encode("""{"ship_id": 5}""", file.MessageTypes[0]));
    }

    [Theory]
    [InlineData("""{"shipId": "five"}""", "$.shipId")]
    [InlineData("""{"status": "SUNK"}""", "$.status")]
    [InlineData("""{"ship": {"nam": "x"}}""", "$.ship.nam")]
    [InlineData("""{"tags": "reefer"}""", "$.tags")]
    [InlineData("""{"tags": ["a", 3]}""", "$.tags[1]")]
    [InlineData("""{"eta": "tomorrow"}""", "$.eta")]
    [InlineData("""{"manifest": "%%%"}""", "$.manifest")]
    [InlineData("""{"captain": "Ada"}""", "$.captain")]
    public void A_Value_That_Does_Not_Fit_Is_Refused_With_Its_Path(string json, string path)
    {
        var file = ProtobufSchemaCompiler.Compile(PortCallProto, s_imports);
        var ex = Assert.Throws<FormatException>(() => KafkaTypedValue.Encode(Registered(), json, file));
        Assert.Contains(path, ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void The_Encoding_Matches_Googles_Own_For_A_Well_Known_Type()
    {
        var timestamp = Google.Protobuf.WellKnownTypes.Timestamp.FromDateTimeOffset(new DateTimeOffset(2026, 12, 8, 10, 0, 0, TimeSpan.Zero));
        Assert.Equal(
            timestamp.ToByteArray(),
            ProtobufJsonCodec.Encode("\"2026-12-08T10:00:00Z\"", Google.Protobuf.WellKnownTypes.Timestamp.Descriptor));
    }

    [Theory]
    [InlineData(new[] { 0 }, new byte[] { 0x00 })]
    [InlineData(new[] { 1 }, new byte[] { 0x02, 0x02 })]
    [InlineData(new[] { 0, 1 }, new byte[] { 0x04, 0x00, 0x02 })]
    [InlineData(new[] { 70 }, new byte[] { 0x02, 0x8C, 0x01 })]
    public void Message_Indexes_Are_Zig_Zag_Varints_With_Their_Count(int[] indexes, byte[] bytes)
    {
        using var ms = new MemoryStream();
        ProtobufMessageIndexes.Write(ms, indexes);
        Assert.Equal(bytes, ms.ToArray());

        var (read, length) = ProtobufMessageIndexes.Read([.. bytes, 0x99]);
        Assert.Equal(indexes, read);
        Assert.Equal(bytes.Length, length);
    }

    [Fact]
    public void Message_Indexes_Name_Nested_Messages()
    {
        var file = ProtobufSchemaCompiler.Compile(PortCallProto, s_imports);
        var pilot = file.MessageTypes[0].NestedTypes.Single(m => m.Name == "Pilot");

        // The map field's entry type (CargoEntry) is a nested message too,
        // declared first, so Pilot is index 1 - as protoc and Confluent count.
        Assert.Equal(["CargoEntry", "Pilot"], file.MessageTypes[0].NestedTypes.Select(m => m.Name));
        Assert.Equal([0, 1], ProtobufMessageIndexes.Of(pilot));
        Assert.Equal([1], ProtobufMessageIndexes.Of(file.MessageTypes[1]));
        Assert.Same(pilot, ProtobufMessageIndexes.Resolve(file, [0, 1]));
        Assert.Throws<FormatException>(() => ProtobufMessageIndexes.Resolve(file, [2]));
        Assert.Throws<FormatException>(() => ProtobufMessageIndexes.Read([0x02]));
    }
}
