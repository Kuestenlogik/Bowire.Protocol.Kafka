// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Buffers.Binary;
using System.Text.Json;
using Confluent.SchemaRegistry;
using Kuestenlogik.Bowire.Models;

namespace Kuestenlogik.Bowire.Protocol.Kafka;

/// <summary>
/// #92: a key or value typed by its Schema Registry subject. It describes
/// the produce form for the schema and encodes the form's JSON in the
/// registry's wire format: magic byte <c>0x00</c>, the schema id as four
/// big-endian bytes, then the body. A Protobuf body starts with the
/// message indexes (#108).
/// </summary>
internal static class KafkaTypedValue
{
    /// <summary>The wire-format prefix: magic byte plus schema id.</summary>
    internal const int PrefixLength = 5;

    /// <summary>The form fields for <paramref name="schema"/>, or null where they cannot be read from it.</summary>
    /// <param name="schema">The subject's schema.</param>
    /// <param name="protobuf">
    /// A Protobuf schema, built with the files it imports
    /// (<see cref="KafkaSchemaRegistry.ProtobufFileAsync"/>).
    /// </param>
    public static BowireMessageInfo? Describe(RegisteredSchema schema, Google.Protobuf.Reflection.FileDescriptor? protobuf = null)
    {
        try
        {
            return schema.SchemaType switch
            {
                SchemaType.Avro => AvroSchemaFields.Describe(Avro.Schema.Parse(schema.SchemaString)),
                SchemaType.Json => JsonSchemaFields.Describe(schema.SchemaString),
                SchemaType.Protobuf => protobuf is null ? null : ProtobufSchemaFields.Describe(ProduceMessage(protobuf)),
                _ => null,
            };
        }
        catch (Exception ex) when (ex is Avro.AvroException or JsonException or FormatException)
        {
            return null;
        }
    }

    /// <summary>
    /// #108: the message a produce builds, the file's first, as a producer of
    /// a generated type for it would. Its message indexes are <c>[0]</c>.
    /// </summary>
    internal static Google.Protobuf.Reflection.MessageDescriptor ProduceMessage(
        Google.Protobuf.Reflection.FileDescriptor file) =>
        file.MessageTypes.Count > 0
            ? file.MessageTypes[0]
            : throw new FormatException("The topic's Protobuf schema declares no message.");

    /// <summary>
    /// Encode <paramref name="json"/> for <paramref name="schema"/>. A
    /// <see cref="FormatException"/> says what does not fit the schema, a
    /// <see cref="NotSupportedException"/> that its type cannot be produced yet.
    /// </summary>
    public static byte[] Encode(RegisteredSchema schema, string json, Google.Protobuf.Reflection.FileDescriptor? protobuf = null)
    {
        byte[] body = schema.SchemaType switch
        {
            SchemaType.Avro => EncodeAvro(schema.SchemaString, json),
            SchemaType.Json => EncodeJson(schema.SchemaString, json),
            SchemaType.Protobuf => EncodeProtobuf(
                protobuf ?? throw new ArgumentException("A Protobuf schema is encoded with its built file.", nameof(protobuf)),
                json),
            _ => throw new NotSupportedException(
                $"Producing to a subject with a {schema.SchemaType} schema is not supported."),
        };
        var framed = new byte[PrefixLength + body.Length];
        BinaryPrimitives.WriteInt32BigEndian(framed.AsSpan(1, 4), schema.Id);
        body.CopyTo(framed, PrefixLength);
        return framed;
    }

    /// <summary>The encoding a schema type is shown as in a produce result.</summary>
    public static string EncodingName(SchemaType type) => type switch
    {
        SchemaType.Avro => "avro",
        SchemaType.Json => "json",
        SchemaType.Protobuf => "protobuf",
        _ => "unknown",
    };

    private static byte[] EncodeAvro(string schemaJson, string json)
    {
        try
        {
            return AvroJsonEncoder.Encode(Avro.Schema.Parse(schemaJson), json);
        }
        catch (Avro.AvroException ex)
        {
            throw new FormatException("The topic's Avro schema cannot be read: " + ex.Message, ex);
        }
    }

    /// <summary>A Protobuf body: the message indexes, then the message.</summary>
    private static byte[] EncodeProtobuf(Google.Protobuf.Reflection.FileDescriptor file, string json)
    {
        var message = ProduceMessage(file);
        using var body = new MemoryStream();
        ProtobufMessageIndexes.Write(body, ProtobufMessageIndexes.Of(message));
        body.Write(ProtobufJsonCodec.Encode(json, message));
        return body.ToArray();
    }

    /// <summary>JSON Schema bodies are the JSON itself, compact.</summary>
    private static byte[] EncodeJson(string schemaJson, string json)
    {
        try
        {
            using var doc = JsonDocument.Parse(json);
            var value = doc.RootElement;
            if (JsonSchemaFields.WrapsValue(schemaJson)
                && value.ValueKind == JsonValueKind.Object
                && value.TryGetProperty("value", out var wrapped))
            {
                value = wrapped;
            }
            return JsonSerializer.SerializeToUtf8Bytes(value);
        }
        catch (JsonException ex)
        {
            throw new FormatException("The message is not JSON: " + ex.Message, ex);
        }
    }
}
