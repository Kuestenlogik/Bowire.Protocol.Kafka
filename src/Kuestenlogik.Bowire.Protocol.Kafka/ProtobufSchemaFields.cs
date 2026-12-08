// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using Google.Protobuf.Reflection;
using Kuestenlogik.Bowire.Models;

namespace Kuestenlogik.Bowire.Protocol.Kafka;

/// <summary>
/// #108: the produce form for a Protobuf message, in the field types the
/// workbench's form renders for gRPC: the scalar type names, <c>enum</c>
/// with its values, <c>message</c> with its fields, a map as a message of
/// <c>key</c> and <c>value</c>.
/// </summary>
/// <remarks>
/// The well-known types are entered in their JSON form: a
/// <c>Timestamp</c> as RFC 3339 text, a <c>Duration</c> as <c>"1.5s"</c>, a
/// wrapper as its bare value. <c>Struct</c>, <c>Value</c> and the like are
/// free-form JSON with no fields to fill in. A message that reaches itself is cut where it
/// recurs and marked truncated.
/// </remarks>
internal static class ProtobufSchemaFields
{
    private const int MaxDepth = 8;

    public static BowireMessageInfo Describe(MessageDescriptor message) =>
        Message(message, new HashSet<string>(StringComparer.Ordinal), 0);

    private static BowireMessageInfo Message(MessageDescriptor message, HashSet<string> path, int depth)
    {
        if (depth >= MaxDepth || !path.Add(message.FullName))
            return new BowireMessageInfo(message.Name, message.FullName, []) { Truncated = true };
        try
        {
            var fields = message.Fields.InDeclarationOrder()
                .Select(f => Field(f, path, depth))
                .ToList();
            return new BowireMessageInfo(message.Name, message.FullName, fields);
        }
        finally
        {
            path.Remove(message.FullName);
        }
    }

    private static BowireFieldInfo Field(FieldDescriptor field, HashSet<string> path, int depth)
    {
        var (type, schemaType) = TypeOf(field);
        BowireMessageInfo? nested = null;
        if (type == "message")
        {
            nested = schemaType == "json"
                ? new BowireMessageInfo(field.MessageType.Name, field.MessageType.FullName, [])
                : field.IsMap
                ? new BowireMessageInfo(field.MessageType.Name, field.MessageType.FullName,
                    [Field(field.MessageType.FindFieldByNumber(1), path, depth + 1),
                     Field(field.MessageType.FindFieldByNumber(2), path, depth + 1)])
                : Message(field.MessageType, path, depth + 1);
        }
        var enumValues = field.FieldType == FieldType.Enum
            ? field.EnumType.Values.Select(v => new BowireEnumValue(v.Name, v.Number)).ToList()
            : null;

        return new BowireFieldInfo(
            Name: field.JsonName,
            Number: field.FieldNumber,
            Type: type,
            Label: field.IsRepeated && !field.IsMap ? "LABEL_REPEATED" : "LABEL_OPTIONAL",
            IsMap: field.IsMap,
            IsRepeated: field.IsRepeated && !field.IsMap,
            MessageType: nested,
            EnumValues: enumValues)
        {
            SchemaType = schemaType,
        };
    }

    /// <summary>The form type of a field, and the format a well-known type is entered in.</summary>
    private static (string Type, string? SchemaType) TypeOf(FieldDescriptor field)
    {
        if (field.FieldType == FieldType.Message && !field.IsMap && ProtobufJsonCodec.IsWellKnown(field.MessageType))
        {
            return field.MessageType.FullName switch
            {
                "google.protobuf.Timestamp" => ("string", "date-time"),
                "google.protobuf.Duration" => ("string", "duration"),
                "google.protobuf.FieldMask" => ("string", "field-mask"),
                "google.protobuf.DoubleValue" => ("double", null),
                "google.protobuf.FloatValue" => ("float", null),
                "google.protobuf.Int64Value" => ("int64", null),
                "google.protobuf.UInt64Value" => ("uint64", null),
                "google.protobuf.Int32Value" => ("int32", null),
                "google.protobuf.UInt32Value" => ("uint32", null),
                "google.protobuf.BoolValue" => ("bool", null),
                "google.protobuf.StringValue" => ("string", null),
                "google.protobuf.BytesValue" => ("bytes", null),
                // Struct, Value, ListValue, Any, Empty: free-form JSON, no
                // fields of their own to fill in (the JSON tab writes them).
                _ => ("message", "json"),
            };
        }
        return (field.FieldType switch
        {
            FieldType.Double => "double",
            FieldType.Float => "float",
            FieldType.Int64 => "int64",
            FieldType.UInt64 => "uint64",
            FieldType.Int32 => "int32",
            FieldType.Fixed64 => "fixed64",
            FieldType.Fixed32 => "fixed32",
            FieldType.Bool => "bool",
            FieldType.String => "string",
            FieldType.Bytes => "bytes",
            FieldType.UInt32 => "uint32",
            FieldType.Enum => "enum",
            FieldType.SFixed32 => "sfixed32",
            FieldType.SFixed64 => "sfixed64",
            FieldType.SInt32 => "sint32",
            FieldType.SInt64 => "sint64",
            _ => "message",
        }, null);
    }
}
