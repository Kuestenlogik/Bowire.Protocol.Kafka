// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using Avro;
using Kuestenlogik.Bowire.Models;

namespace Kuestenlogik.Bowire.Protocol.Kafka;

/// <summary>
/// #92: an Avro schema as the fields of a produce form. A record's fields
/// become the form's fields; any other top-level schema becomes one field,
/// <c>value</c>. <see cref="AvroJsonEncoder"/> reads the form's JSON back
/// with the same rules.
/// </summary>
internal static class AvroSchemaFields
{
    /// <summary>The form for a value or key of <paramref name="schema"/>.</summary>
    public static BowireMessageInfo Describe(Schema schema)
    {
        if (schema is RecordSchema record) return Message(record);
        return new BowireMessageInfo("Value", "avro.Value", [Field("value", 1, schema, required: !IsNullable(schema), doc: null)]);
    }

    private static BowireMessageInfo Message(RecordSchema record)
    {
        var fields = new List<BowireFieldInfo>();
        var number = 1;
        foreach (var field in record.Fields)
        {
            var required = field.DefaultValue is null && !IsNullable(field.Schema);
            fields.Add(Field(field.Name, number++, field.Schema, required, field.Documentation));
        }
        return new BowireMessageInfo(record.Name, record.Fullname, fields);
    }

    private static BowireFieldInfo Field(string name, int number, Schema schema, bool required, string? doc)
    {
        var inner = NonNull(schema);
        var repeated = false;
        var map = false;
        if (inner is ArraySchema array)
        {
            repeated = true;
            inner = NonNull(array.ItemSchema);
        }
        else if (inner is MapSchema mapSchema)
        {
            map = true;
            inner = NonNull(mapSchema.ValueSchema);
        }

        var (type, message, enumValues, hint) = Shape(inner);
        return new BowireFieldInfo(name, number, type, repeated ? "LABEL_REPEATED" : "LABEL_OPTIONAL",
            map, repeated, message, enumValues)
        {
            Required = required,
            SchemaType = "avro",
            Description = Join(doc, hint, schema is UnionSchema u && NonNullBranches(u).Count > 1
                ? "One of: " + string.Join(", ", NonNullBranches(u).Select(b => b.Fullname)) + "."
                : null),
            IsBinary = type == "bytes",
        };
    }

    private static (string Type, BowireMessageInfo? Message, List<BowireEnumValue>? Enum, string? Hint) Shape(Schema schema)
    {
        if (schema is LogicalSchema logical) return Logical(logical);
        return schema switch
        {
            RecordSchema record => ("message", Message(record), null, null),
            EnumSchema e => ("enum", null, e.Symbols.Select((s, i) => new BowireEnumValue(s, i)).ToList(), null),
            FixedSchema f => ("bytes", null, null, $"Base64, exactly {f.Size} bytes."),
            PrimitiveSchema p => p.Tag switch
            {
                Schema.Type.Boolean => ("bool", null, null, null),
                Schema.Type.Int => ("int32", null, null, null),
                Schema.Type.Long => ("int64", null, null, null),
                Schema.Type.Float => ("float", null, null, null),
                Schema.Type.Double => ("double", null, null, null),
                Schema.Type.Bytes => ("bytes", null, null, "Base64."),
                _ => ("string", null, null, null),
            },
            _ => ("string", null, null, null),
        };
    }

    private static (string, BowireMessageInfo?, List<BowireEnumValue>?, string?) Logical(LogicalSchema schema) =>
        schema.LogicalTypeName switch
        {
            "decimal" => ("string", null, null, "Decimal, as text, e.g. \"19.95\"."),
            "uuid" => ("string", null, null, "UUID."),
            "date" => ("string", null, null, "Date, e.g. \"2026-12-08\", or days since 1970-01-01."),
            "time-millis" or "time-micros" => ("string", null, null, "Time of day, e.g. \"13:45:00\"."),
            "timestamp-millis" or "timestamp-micros" or "local-timestamp-millis" or "local-timestamp-micros"
                => ("string", null, null, "Timestamp, e.g. \"2026-12-08T13:45:00Z\", or epoch milliseconds."),
            _ => Shape(schema.BaseSchema),
        };

    internal static bool IsNullable(Schema schema) =>
        schema is UnionSchema u && u.Schemas.Any(s => s.Tag == Schema.Type.Null);

    private static List<Schema> NonNullBranches(UnionSchema union) =>
        union.Schemas.Where(s => s.Tag != Schema.Type.Null).ToList();

    /// <summary>The schema a nullable union stands for; a wider union shows its first branch.</summary>
    private static Schema NonNull(Schema schema) =>
        schema is UnionSchema u && NonNullBranches(u) is { Count: > 0 } branches ? branches[0] : schema;

    private static string? Join(params string?[] parts)
    {
        var text = string.Join(" ", parts.Where(p => !string.IsNullOrWhiteSpace(p)));
        return text.Length == 0 ? null : text;
    }
}
