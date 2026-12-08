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
/// big-endian bytes, then the body.
/// </summary>
internal static class KafkaTypedValue
{
    /// <summary>The wire-format prefix: magic byte plus schema id.</summary>
    internal const int PrefixLength = 5;

    /// <summary>The form fields for <paramref name="schema"/>, or null where they cannot be read from it.</summary>
    public static BowireMessageInfo? Describe(RegisteredSchema schema)
    {
        try
        {
            return schema.SchemaType switch
            {
                SchemaType.Avro => AvroSchemaFields.Describe(Avro.Schema.Parse(schema.SchemaString)),
                SchemaType.Json => JsonSchemaFields.Describe(schema.SchemaString),
                _ => null,
            };
        }
        catch (Exception ex) when (ex is Avro.AvroException or JsonException)
        {
            return null;
        }
    }

    /// <summary>
    /// Encode <paramref name="json"/> for <paramref name="schema"/>. A
    /// <see cref="FormatException"/> says what does not fit the schema, a
    /// <see cref="NotSupportedException"/> that its type cannot be produced yet.
    /// </summary>
    public static byte[] Encode(RegisteredSchema schema, string json)
    {
        byte[] body = schema.SchemaType switch
        {
            SchemaType.Avro => EncodeAvro(schema.SchemaString, json),
            SchemaType.Json => EncodeJson(schema.SchemaString, json),
            _ => throw new NotSupportedException(
                $"Producing to a subject with a {schema.SchemaType} schema is not supported yet; Avro and JSON Schema are."),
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
