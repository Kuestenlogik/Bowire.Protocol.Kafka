// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Globalization;
using System.Numerics;
using System.Text.Json;
using System.Text.Json.Nodes;
using Google.Protobuf;
using Google.Protobuf.Reflection;
using Google.Protobuf.WellKnownTypes;

namespace Kuestenlogik.Bowire.Protocol.Kafka;

/// <summary>
/// #108: JSON to Protobuf binary and back, from descriptors alone. A
/// subject's message has no generated type, and Google.Protobuf for C# has
/// no dynamic message, so this writes and reads the wire format field by
/// field.
/// </summary>
/// <remarks>
/// <para>
/// The codec of Bowire's gRPC plugin (<c>GrpcInvoker</c>), in parallel here
/// until the overlap is extracted, with two differences. Encoding is
/// strict: a field the message does not have, or a value of the wrong kind,
/// is a <see cref="FormatException"/> naming its JSON path, as Avro and JSON
/// Schema produce are, rather than dropped. And the well-known types
/// (<c>Timestamp</c>, <c>Duration</c>, the wrappers, <c>Struct</c>, …) take
/// and give their proto3 JSON form (<c>"2026-12-08T10:00:00Z"</c>), through
/// Google.Protobuf's own types.
/// </para>
/// <para>
/// Fields are matched by their proto name or their JSON name. Decoded
/// messages use the JSON names; 64-bit integers stay numbers.
/// </para>
/// </remarks>
internal static class ProtobufJsonCodec
{
    /// <summary>The generated well-known types, by full name.</summary>
    private static readonly Dictionary<string, MessageDescriptor> s_wellKnown = new MessageDescriptor[]
    {
        Timestamp.Descriptor, Duration.Descriptor, FieldMask.Descriptor, Struct.Descriptor, Value.Descriptor,
        ListValue.Descriptor, Empty.Descriptor, Any.Descriptor,
        DoubleValue.Descriptor, FloatValue.Descriptor, Int64Value.Descriptor, UInt64Value.Descriptor,
        Int32Value.Descriptor, UInt32Value.Descriptor, BoolValue.Descriptor, StringValue.Descriptor,
        BytesValue.Descriptor,
    }.ToDictionary(d => d.FullName, StringComparer.Ordinal);

    /// <summary>Whether <paramref name="message"/> is a well-known type with a JSON form of its own.</summary>
    public static bool IsWellKnown(MessageDescriptor message) => s_wellKnown.ContainsKey(message.FullName);

    /// <summary>Encode <paramref name="json"/> as <paramref name="message"/>.</summary>
    /// <exception cref="FormatException">What does not fit, with its JSON path.</exception>
    public static byte[] Encode(string json, MessageDescriptor message)
    {
        JsonDocument doc;
        try
        {
            doc = JsonDocument.Parse(json);
        }
        catch (JsonException ex)
        {
            throw new FormatException("The message is not JSON: " + ex.Message, ex);
        }
        using (doc)
        {
            return EncodeMessage(doc.RootElement, message, "$");
        }
    }

    /// <summary>Decode <paramref name="body"/> as <paramref name="message"/>, to compact JSON.</summary>
    /// <exception cref="InvalidProtocolBufferException">Bytes that are not this message.</exception>
    public static string Decode(ReadOnlySpan<byte> body, MessageDescriptor message) =>
        DecodeMessage(body.ToArray(), message)?.ToJsonString() ?? "null";

    // ---- encode ----

    private static byte[] EncodeMessage(JsonElement element, MessageDescriptor message, string path)
    {
        // A well-known type in its own JSON form: Timestamp and Duration as
        // text, a wrapper as its bare value, Struct and its kin as any JSON.
        // Given as an object of its fields instead, it is encoded like any
        // other message.
        if (s_wellKnown.TryGetValue(message.FullName, out var generated)
            && (element.ValueKind != JsonValueKind.Object
                || message.FullName is "google.protobuf.Struct" or "google.protobuf.Value"
                    or "google.protobuf.Any" or "google.protobuf.Empty"))
        {
            try
            {
                return JsonParser.Default.Parse(element.GetRawText(), generated).ToByteArray();
            }
            catch (InvalidProtocolBufferException ex)
            {
                throw new FormatException($"{path}: not a {message.Name}: {ex.Message}", ex);
            }
            catch (InvalidJsonException ex)
            {
                throw new FormatException($"{path}: not a {message.Name}: {ex.Message}", ex);
            }
        }
        if (element.ValueKind != JsonValueKind.Object)
            throw new FormatException($"{path}: expected an object for {message.Name}, got {Kind(element)}.");

        using var ms = new MemoryStream();
        using (var output = new CodedOutputStream(ms, leaveOpen: true))
        {
            foreach (var property in element.EnumerateObject())
            {
                var field = message.FindFieldByName(property.Name)
                    ?? message.Fields.InFieldNumberOrder().FirstOrDefault(f => f.JsonName == property.Name)
                    ?? throw new FormatException($"{path}.{property.Name}: {message.Name} has no such field.");
                var fieldPath = path + "." + property.Name;
                if (property.Value.ValueKind == JsonValueKind.Null) continue;

                if (field.IsMap)
                {
                    if (property.Value.ValueKind != JsonValueKind.Object)
                        throw new FormatException($"{fieldPath}: expected an object (a map), got {Kind(property.Value)}.");
                    WriteMap(output, field, property.Value, fieldPath);
                }
                else if (field.IsRepeated)
                {
                    if (property.Value.ValueKind != JsonValueKind.Array)
                        throw new FormatException($"{fieldPath}: expected an array, got {Kind(property.Value)}.");
                    var i = 0;
                    foreach (var item in property.Value.EnumerateArray())
                        WriteField(output, field, item, $"{fieldPath}[{i++}]");
                }
                else
                {
                    WriteField(output, field, property.Value, fieldPath);
                }
            }
        }
        return ms.ToArray();
    }

    private static void WriteMap(CodedOutputStream output, FieldDescriptor field, JsonElement map, string path)
    {
        var keyField = field.MessageType.FindFieldByNumber(1);
        var valueField = field.MessageType.FindFieldByNumber(2);
        foreach (var entry in map.EnumerateObject())
        {
            using var ms = new MemoryStream();
            using (var entryOutput = new CodedOutputStream(ms, leaveOpen: true))
            {
                // The key arrives as the property name.
                var key = keyField.FieldType == FieldType.Bool
                    ? JsonSerializer.SerializeToElement(entry.Name == "true")
                    : JsonSerializer.SerializeToElement(entry.Name);
                WriteField(entryOutput, keyField, key, $"{path}.{entry.Name}");
                WriteField(entryOutput, valueField, entry.Value, $"{path}.{entry.Name}");
            }
            output.WriteTag(field.FieldNumber, WireFormat.WireType.LengthDelimited);
            output.WriteBytes(ByteString.CopyFrom(ms.ToArray()));
        }
    }

    private static void WriteField(CodedOutputStream output, FieldDescriptor field, JsonElement value, string path)
    {
        if (field.FieldType == FieldType.Message)
        {
            var bytes = EncodeMessage(value, field.MessageType, path);
            output.WriteTag(field.FieldNumber, WireFormat.WireType.LengthDelimited);
            output.WriteBytes(ByteString.CopyFrom(bytes));
            return;
        }

        output.WriteTag(WireFormat.MakeTag(field.FieldNumber, WireTypeOf(field)));
        switch (field.FieldType)
        {
            case FieldType.String:
                output.WriteString(value.ValueKind == JsonValueKind.String
                    ? value.GetString()!
                    : throw Mismatch(path, "a string", value));
                break;
            case FieldType.Int32: output.WriteInt32(Integer<int>(value, path)); break;
            case FieldType.Int64: output.WriteInt64(Integer<long>(value, path)); break;
            case FieldType.SInt32: output.WriteSInt32(Integer<int>(value, path)); break;
            case FieldType.SInt64: output.WriteSInt64(Integer<long>(value, path)); break;
            case FieldType.UInt32: output.WriteUInt32(Integer<uint>(value, path)); break;
            case FieldType.UInt64: output.WriteUInt64(Integer<ulong>(value, path)); break;
            case FieldType.Fixed32: output.WriteFixed32(Integer<uint>(value, path)); break;
            case FieldType.Fixed64: output.WriteFixed64(Integer<ulong>(value, path)); break;
            case FieldType.SFixed32: output.WriteSFixed32(Integer<int>(value, path)); break;
            case FieldType.SFixed64: output.WriteSFixed64(Integer<long>(value, path)); break;
            case FieldType.Double: output.WriteDouble(Number(value, path)); break;
            case FieldType.Float: output.WriteFloat((float)Number(value, path)); break;
            case FieldType.Bool:
                output.WriteBool(value.ValueKind switch
                {
                    JsonValueKind.True => true,
                    JsonValueKind.False => false,
                    _ => throw Mismatch(path, "true or false", value),
                });
                break;
            case FieldType.Bytes:
                if (value.ValueKind != JsonValueKind.String) throw Mismatch(path, "base64 text", value);
                ByteString bytes;
                try
                {
                    bytes = ByteString.FromBase64(value.GetString()!);
                }
                catch (FormatException ex)
                {
                    throw new FormatException($"{path}: not base64.", ex);
                }
                output.WriteBytes(bytes);
                break;
            case FieldType.Enum:
                output.WriteEnum(value.ValueKind switch
                {
                    JsonValueKind.Number when value.TryGetInt32(out var number) => number,
                    JsonValueKind.String => field.EnumType.FindValueByName(value.GetString()!)?.Number
                        ?? throw new FormatException(
                            $"{path}: '{value.GetString()}' is not a value of {field.EnumType.Name} "
                            + $"({string.Join(", ", field.EnumType.Values.Select(v => v.Name))})."),
                    _ => throw Mismatch(path, "an enum name", value),
                });
                break;
            default:
                throw new FormatException($"{path}: fields of type {field.FieldType} cannot be produced.");
        }
    }

    private static WireFormat.WireType WireTypeOf(FieldDescriptor field) => field.FieldType switch
    {
        FieldType.Double or FieldType.Fixed64 or FieldType.SFixed64 => WireFormat.WireType.Fixed64,
        FieldType.Float or FieldType.Fixed32 or FieldType.SFixed32 => WireFormat.WireType.Fixed32,
        FieldType.String or FieldType.Bytes or FieldType.Message => WireFormat.WireType.LengthDelimited,
        _ => WireFormat.WireType.Varint,
    };

    /// <summary>An integer from a JSON number or, as proto3 JSON writes 64-bit ones, a string.</summary>
    private static T Integer<T>(JsonElement value, string path) where T : IBinaryInteger<T>
    {
        var text = value.ValueKind switch
        {
            JsonValueKind.Number => value.GetRawText(),
            JsonValueKind.String => value.GetString(),
            _ => throw Mismatch(path, "an integer", value),
        };
        return T.TryParse(text, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var parsed)
            ? parsed
            : throw new FormatException($"{path}: {text} is not an integer that fits.");
    }

    private static double Number(JsonElement value, string path) => value.ValueKind switch
    {
        JsonValueKind.Number => value.GetDouble(),
        JsonValueKind.String when double.TryParse(value.GetString(), NumberStyles.Float, CultureInfo.InvariantCulture, out var d) => d,
        _ => throw Mismatch(path, "a number", value),
    };

    private static FormatException Mismatch(string path, string expected, JsonElement value) =>
        new($"{path}: expected {expected}, got {Kind(value)}.");

    private static string Kind(JsonElement value) => value.ValueKind switch
    {
        JsonValueKind.Object => "an object",
        JsonValueKind.Array => "an array",
        JsonValueKind.String => "a string",
        JsonValueKind.Number => "a number",
        JsonValueKind.True or JsonValueKind.False => "a boolean",
        _ => "null",
    };

    // ---- decode ----

    private static JsonNode? DecodeMessage(byte[] data, MessageDescriptor message)
    {
        if (s_wellKnown.TryGetValue(message.FullName, out var generated))
            return JsonNode.Parse(JsonFormatter.Default.Format(generated.Parser.ParseFrom(data)));

        var result = new JsonObject();
        using var input = new CodedInputStream(data);
        while (!input.IsAtEnd)
        {
            var tag = input.ReadTag();
            if (tag == 0) break;
            var field = message.FindFieldByNumber(WireFormat.GetTagFieldNumber(tag));
            if (field is null)
            {
                input.SkipLastField();
                continue;
            }
            var wireType = WireFormat.GetTagWireType(tag);

            if (field.IsMap)
            {
                if (result[field.JsonName] is not JsonObject map)
                {
                    map = [];
                    result[field.JsonName] = map;
                }
                var (key, value) = ReadMapEntry(input, field);
                map[key] = value;
            }
            else if (field.IsRepeated)
            {
                if (result[field.JsonName] is not JsonArray list)
                {
                    list = [];
                    result[field.JsonName] = list;
                }
                // proto3 packs repeated scalars: one length-delimited record
                // with the elements back to back. Unpacked ones are accepted.
                if (wireType == WireFormat.WireType.LengthDelimited && IsPackable(field))
                {
                    using var packed = new CodedInputStream(input.ReadBytes().ToByteArray());
                    while (!packed.IsAtEnd) list.Add(ReadValue(packed, field));
                }
                else
                {
                    list.Add(ReadValue(input, field));
                }
            }
            else
            {
                result[field.JsonName] = ReadValue(input, field);
            }
        }
        return result;
    }

    private static (string Key, JsonNode? Value) ReadMapEntry(CodedInputStream input, FieldDescriptor field)
    {
        var keyField = field.MessageType.FindFieldByNumber(1);
        var valueField = field.MessageType.FindFieldByNumber(2);
        JsonNode? key = null, value = null;
        using var entry = new CodedInputStream(input.ReadBytes().ToByteArray());
        while (!entry.IsAtEnd)
        {
            var tag = entry.ReadTag();
            if (tag == 0) break;
            switch (WireFormat.GetTagFieldNumber(tag))
            {
                case 1: key = ReadValue(entry, keyField); break;
                case 2: value = ReadValue(entry, valueField); break;
                default: entry.SkipLastField(); break;
            }
        }
        // A writer may leave a default key or value out of the entry.
        var keyText = key switch
        {
            null => keyField.FieldType == FieldType.Bool ? "false" : keyField.FieldType == FieldType.String ? "" : "0",
            JsonValue v when v.TryGetValue<string>(out var s) => s,
            _ => key.ToJsonString(),
        };
        return (keyText, value ?? Default(valueField));
    }

    private static JsonNode? Default(FieldDescriptor field) => field.FieldType switch
    {
        FieldType.String or FieldType.Bytes => JsonValue.Create(""),
        FieldType.Bool => JsonValue.Create(false),
        FieldType.Enum => JsonValue.Create(field.EnumType.FindValueByNumber(0)?.Name ?? "0"),
        FieldType.Message => new JsonObject(),
        _ => JsonValue.Create(0),
    };

    private static bool IsPackable(FieldDescriptor field) =>
        field.FieldType is not (FieldType.String or FieldType.Bytes or FieldType.Message or FieldType.Group);

    private static JsonNode? ReadValue(CodedInputStream input, FieldDescriptor field) => field.FieldType switch
    {
        FieldType.String => JsonValue.Create(input.ReadString()),
        FieldType.Int32 => JsonValue.Create(input.ReadInt32()),
        FieldType.Int64 => JsonValue.Create(input.ReadInt64()),
        FieldType.SInt32 => JsonValue.Create(input.ReadSInt32()),
        FieldType.SInt64 => JsonValue.Create(input.ReadSInt64()),
        FieldType.UInt32 => JsonValue.Create(input.ReadUInt32()),
        FieldType.UInt64 => JsonValue.Create(input.ReadUInt64()),
        FieldType.Fixed32 => JsonValue.Create(input.ReadFixed32()),
        FieldType.Fixed64 => JsonValue.Create(input.ReadFixed64()),
        FieldType.SFixed32 => JsonValue.Create(input.ReadSFixed32()),
        FieldType.SFixed64 => JsonValue.Create(input.ReadSFixed64()),
        FieldType.Double => JsonValue.Create(input.ReadDouble()),
        FieldType.Float => JsonValue.Create(input.ReadFloat()),
        FieldType.Bool => JsonValue.Create(input.ReadBool()),
        FieldType.Bytes => JsonValue.Create(input.ReadBytes().ToBase64()),
        FieldType.Enum => EnumName(input.ReadEnum(), field),
        FieldType.Message => DecodeMessage(input.ReadBytes().ToByteArray(), field.MessageType),
        _ => Skip(input),
    };

    private static JsonValue EnumName(int number, FieldDescriptor field) =>
        field.EnumType.FindValueByNumber(number)?.Name is { } name
            ? JsonValue.Create(name)
            : JsonValue.Create(number);

    private static JsonNode? Skip(CodedInputStream input)
    {
        input.SkipLastField();
        return null;
    }
}
