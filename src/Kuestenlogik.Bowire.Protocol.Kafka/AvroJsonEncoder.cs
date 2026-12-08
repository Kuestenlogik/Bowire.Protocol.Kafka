// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Globalization;
using System.Numerics;
using System.Text.Json;
using Avro;
using Avro.Generic;
using Avro.IO;

namespace Kuestenlogik.Bowire.Protocol.Kafka;

/// <summary>
/// #92: the JSON a produce form sends, as Avro binary for its schema. It reads the shape
/// <see cref="AvroSchemaFields"/> describes: a record's fields at the top,
/// any other schema under <c>value</c>.
/// </summary>
/// <remarks>
/// The JSON is the plain value, not Avro's JSON encoding: a union takes the
/// value of one of its branches, bytes and fixed take base64, logical types
/// take their readable text (<c>"19.95"</c>, an ISO date). A union value may
/// also name its branch, <c>{"string": "x"}</c>, where the value alone is
/// ambiguous.
/// </remarks>
internal static class AvroJsonEncoder
{
    /// <summary>Encode <paramref name="json"/>; a <see cref="FormatException"/> says what does not fit the schema.</summary>
    public static byte[] Encode(Schema schema, string json)
    {
        JsonElement root;
        try
        {
            using var doc = JsonDocument.Parse(json);
            root = doc.RootElement.Clone();
        }
        catch (JsonException ex)
        {
            throw new FormatException("The message is not JSON: " + ex.Message);
        }

        if (schema is not RecordSchema
            && root.ValueKind == JsonValueKind.Object
            && root.TryGetProperty("value", out var wrapped))
        {
            root = wrapped;
        }

        var datum = Datum(schema, root, "$");
        using var stream = new MemoryStream();
        new GenericDatumWriter<object?>(schema).Write(datum, new BinaryEncoder(stream));
        return stream.ToArray();
    }

    private static object? Datum(Schema schema, JsonElement value, string path)
    {
        switch (schema)
        {
            case LogicalSchema logical:
                return Logical(logical, value, path);
            case UnionSchema union:
                return Union(union, value, path);
            case RecordSchema record:
                return Record(record, value, path);
            case EnumSchema e:
                {
                    var symbol = value.ValueKind == JsonValueKind.String ? value.GetString()! : null;
                    if (symbol is null || !e.Symbols.Contains(symbol))
                        throw Mismatch(path, "one of " + string.Join(", ", e.Symbols), value);
                    return new GenericEnum(e, symbol);
                }
            case FixedSchema f:
                {
                    var bytes = Base64(value, path);
                    if (bytes.Length != f.Size) throw new FormatException($"{path}: needs exactly {f.Size} bytes, got {bytes.Length}.");
                    return new GenericFixed(f, bytes);
                }
            case ArraySchema array:
                {
                    if (value.ValueKind != JsonValueKind.Array) throw Mismatch(path, "an array", value);
                    var items = new object?[value.GetArrayLength()];
                    var i = 0;
                    foreach (var item in value.EnumerateArray())
                    {
                        items[i] = Datum(array.ItemSchema, item, $"{path}[{i}]");
                        i++;
                    }
                    return items;
                }
            case MapSchema map:
                {
                    if (value.ValueKind != JsonValueKind.Object) throw Mismatch(path, "an object", value);
                    var entries = new Dictionary<string, object?>(StringComparer.Ordinal);
                    foreach (var p in value.EnumerateObject())
                        entries[p.Name] = Datum(map.ValueSchema, p.Value, path + "." + p.Name);
                    return entries;
                }
            default:
                return Primitive(schema, value, path);
        }
    }

    private static GenericRecord Record(RecordSchema schema, JsonElement value, string path)
    {
        if (value.ValueKind != JsonValueKind.Object) throw Mismatch(path, "an object", value);
        var record = new GenericRecord(schema);
        foreach (var field in schema.Fields)
        {
            var fieldPath = path + "." + field.Name;
            if (value.TryGetProperty(field.Name, out var given))
            {
                record.Add(field.Name, Datum(field.Schema, given, fieldPath));
            }
            else if (field.DefaultValue is not null)
            {
                using var fallback = JsonDocument.Parse(field.DefaultValue.ToString(Newtonsoft.Json.Formatting.None));
                // A default names the union's first branch, never a branch by name.
                var schemaOfDefault = field.Schema is UnionSchema u ? u.Schemas[0] : field.Schema;
                record.Add(field.Name, Datum(schemaOfDefault, fallback.RootElement, fieldPath));
            }
            else if (AvroSchemaFields.IsNullable(field.Schema))
            {
                record.Add(field.Name, null);
            }
            else
            {
                throw new FormatException($"{fieldPath}: is required.");
            }
        }
        return record;
    }

    private static object? Union(UnionSchema union, JsonElement value, string path)
    {
        if (value.ValueKind == JsonValueKind.Null)
        {
            if (union.Schemas.Any(s => s.Tag == Schema.Type.Null)) return null;
            throw Mismatch(path, "a value", value);
        }

        // {"branch-name": value} picks a branch by name.
        if (value.ValueKind == JsonValueKind.Object)
        {
            using var props = value.EnumerateObject();
            var only = props.Take(2).ToList();
            if (only.Count == 1
                && union.Schemas.FirstOrDefault(s => s.Tag != Schema.Type.Null && (s.Fullname == only[0].Name || s.Name == only[0].Name)) is { } named)
            {
                return Datum(named, only[0].Value, path);
            }
        }

        FormatException? last = null;
        foreach (var branch in union.Schemas.Where(s => s.Tag != Schema.Type.Null))
        {
            try
            {
                return Datum(branch, value, path);
            }
            catch (FormatException ex)
            {
                last = ex;
            }
        }
        throw last ?? Mismatch(path, "a value", value);
    }

    private static object? Primitive(Schema schema, JsonElement value, string path)
    {
        switch (schema.Tag)
        {
            case Schema.Type.Null:
                if (value.ValueKind != JsonValueKind.Null) throw Mismatch(path, "null", value);
                return null;
            case Schema.Type.Boolean:
                if (value.ValueKind is not (JsonValueKind.True or JsonValueKind.False)) throw Mismatch(path, "true or false", value);
                return value.GetBoolean();
            case Schema.Type.Int:
                if (value.ValueKind == JsonValueKind.Number && value.TryGetInt32(out var i)) return i;
                throw Mismatch(path, "a 32-bit integer", value);
            case Schema.Type.Long:
                if (value.ValueKind == JsonValueKind.Number && value.TryGetInt64(out var l)) return l;
                throw Mismatch(path, "a 64-bit integer", value);
            case Schema.Type.Float:
                if (value.ValueKind == JsonValueKind.Number) return value.GetSingle();
                throw Mismatch(path, "a number", value);
            case Schema.Type.Double:
                if (value.ValueKind == JsonValueKind.Number) return value.GetDouble();
                throw Mismatch(path, "a number", value);
            case Schema.Type.Bytes:
                return Base64(value, path);
            case Schema.Type.String:
                if (value.ValueKind != JsonValueKind.String) throw Mismatch(path, "a string", value);
                return value.GetString();
            default:
                throw new FormatException($"{path}: Avro type '{schema.Tag}' is not supported.");
        }
    }

    private static object Logical(LogicalSchema schema, JsonElement value, string path)
    {
        switch (schema.LogicalTypeName)
        {
            case "decimal":
                {
                    var scale = int.Parse(schema.GetProperty("scale") ?? "0", CultureInfo.InvariantCulture);
                    var text = value.ValueKind switch
                    {
                        JsonValueKind.String => value.GetString()!,
                        JsonValueKind.Number => value.GetRawText(),
                        _ => throw Mismatch(path, "a decimal", value),
                    };
                    return new AvroDecimal(Unscaled(text, scale, path), scale);
                }
            case "uuid":
                if (value.ValueKind == JsonValueKind.String && Guid.TryParse(value.GetString(), out var guid)) return guid;
                throw Mismatch(path, "a UUID", value);
            case "date":
                if (value.ValueKind == JsonValueKind.Number && value.TryGetInt32(out var days))
                    return DateTime.UnixEpoch.AddDays(days);
                if (value.ValueKind == JsonValueKind.String
                    && DateTime.TryParseExact(value.GetString(), "yyyy-MM-dd", CultureInfo.InvariantCulture,
                        DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out var date))
                    return date;
                throw Mismatch(path, "a date (yyyy-MM-dd)", value);
            case "time-millis":
            case "time-micros":
                if (value.ValueKind == JsonValueKind.String
                    && TimeSpan.TryParse(value.GetString(), CultureInfo.InvariantCulture, out var time))
                    return time;
                throw Mismatch(path, "a time of day (HH:mm:ss)", value);
            case "timestamp-millis":
            case "timestamp-micros":
            case "local-timestamp-millis":
            case "local-timestamp-micros":
                if (value.ValueKind == JsonValueKind.Number && value.TryGetInt64(out var ms))
                    return DateTime.UnixEpoch.AddMilliseconds(ms);
                if (value.ValueKind == JsonValueKind.String
                    && DateTimeOffset.TryParse(value.GetString(), CultureInfo.InvariantCulture,
                        DateTimeStyles.AssumeUniversal, out var at))
                    return at.UtcDateTime;
                throw Mismatch(path, "a timestamp (ISO 8601 or epoch milliseconds)", value);
            default:
                return Datum(schema.BaseSchema, value, path)!;
        }
    }

    /// <summary>The unscaled integer of <paramref name="text"/> at <paramref name="scale"/>, exactly.</summary>
    private static BigInteger Unscaled(string text, int scale, string path)
    {
        var s = text.Trim();
        var negative = s.StartsWith('-');
        if (negative || s.StartsWith('+')) s = s[1..];
        var dot = s.IndexOf('.', StringComparison.Ordinal);
        var whole = dot < 0 ? s : s[..dot];
        var fraction = dot < 0 ? string.Empty : s[(dot + 1)..];
        if (whole.Length == 0) whole = "0";
        if (!whole.All(char.IsAsciiDigit) || !fraction.All(char.IsAsciiDigit))
            throw new FormatException($"{path}: '{text}' is not a decimal.");
        if (fraction.Length > scale)
        {
            if (fraction[scale..].Any(c => c != '0'))
                throw new FormatException($"{path}: '{text}' has more than {scale} decimal places.");
            fraction = fraction[..scale];
        }
        var unscaled = BigInteger.Parse(whole + fraction.PadRight(scale, '0'), CultureInfo.InvariantCulture);
        return negative ? -unscaled : unscaled;
    }

    private static byte[] Base64(JsonElement value, string path)
    {
        if (value.ValueKind == JsonValueKind.String && value.TryGetBytesFromBase64(out var bytes)) return bytes;
        throw Mismatch(path, "base64 text", value);
    }

    private static FormatException Mismatch(string path, string expected, JsonElement value) =>
        new($"{path}: expected {expected}, got {Describe(value)}.");

    private static string Describe(JsonElement value) => value.ValueKind switch
    {
        JsonValueKind.Object => "an object",
        JsonValueKind.Array => "an array",
        JsonValueKind.Null => "null",
        _ => value.GetRawText(),
    };
}
