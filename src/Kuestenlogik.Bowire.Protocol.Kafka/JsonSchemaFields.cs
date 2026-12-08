// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using Kuestenlogik.Bowire.Models;

namespace Kuestenlogik.Bowire.Protocol.Kafka;

/// <summary>
/// #92: a JSON Schema from the registry as the fields of a produce form. An
/// object's properties become the form's fields; any other top-level schema
/// becomes one field, <c>value</c>, as with Avro.
/// </summary>
internal static class JsonSchemaFields
{
    public static BowireMessageInfo Describe(string schemaJson)
    {
        using var doc = JsonDocument.Parse(schemaJson);
        var root = doc.RootElement;
        if (IsObject(root)) return Message(root, Title(root) ?? "Value");
        return new BowireMessageInfo("Value", "json.Value", [Field("value", 1, root, required: true)]);
    }

    /// <summary>Whether a form for <paramref name="schemaJson"/> wraps the value in a <c>value</c> field.</summary>
    public static bool WrapsValue(string schemaJson)
    {
        using var doc = JsonDocument.Parse(schemaJson);
        return !IsObject(doc.RootElement);
    }

    private static BowireMessageInfo Message(JsonElement schema, string name)
    {
        var required = schema.TryGetProperty("required", out var r) && r.ValueKind == JsonValueKind.Array
            ? r.EnumerateArray().Where(e => e.ValueKind == JsonValueKind.String).Select(e => e.GetString()!).ToHashSet(StringComparer.Ordinal)
            : [];
        var fields = new List<BowireFieldInfo>();
        if (schema.TryGetProperty("properties", out var props) && props.ValueKind == JsonValueKind.Object)
        {
            var number = 1;
            foreach (var p in props.EnumerateObject())
                fields.Add(Field(p.Name, number++, p.Value, required.Contains(p.Name)));
        }
        return new BowireMessageInfo(name, "json." + name, fields);
    }

    private static BowireFieldInfo Field(string name, int number, JsonElement schema, bool required)
    {
        var repeated = Type(schema) == "array";
        var element = repeated && schema.TryGetProperty("items", out var items) ? items : schema;

        List<BowireEnumValue>? enumValues = null;
        if (element.TryGetProperty("enum", out var e) && e.ValueKind == JsonValueKind.Array)
            enumValues = e.EnumerateArray().Select((v, i) => new BowireEnumValue(v.ValueKind == JsonValueKind.String ? v.GetString()! : v.GetRawText(), i)).ToList();

        var type = enumValues is not null ? "enum" : Type(element) switch
        {
            "object" => "message",
            "integer" => "int64",
            "number" => "double",
            "boolean" => "bool",
            _ => "string",
        };
        var message = type == "message" ? Message(element, Title(element) ?? Pascal(name)) : null;

        return new BowireFieldInfo(name, number, type, repeated ? "LABEL_REPEATED" : "LABEL_OPTIONAL",
            false, repeated, message, enumValues)
        {
            Required = required,
            SchemaType = "json",
            Description = element.TryGetProperty("description", out var d) && d.ValueKind == JsonValueKind.String ? d.GetString() : null,
        };
    }

    private static bool IsObject(JsonElement schema) =>
        Type(schema) == "object" || (schema.ValueKind == JsonValueKind.Object && schema.TryGetProperty("properties", out _));

    /// <summary>The schema's type; of <c>["string", "null"]</c>, the one that is not null.</summary>
    private static string? Type(JsonElement schema)
    {
        if (schema.ValueKind != JsonValueKind.Object || !schema.TryGetProperty("type", out var t)) return null;
        if (t.ValueKind == JsonValueKind.String) return t.GetString();
        if (t.ValueKind == JsonValueKind.Array)
            return t.EnumerateArray().Select(x => x.GetString()).FirstOrDefault(x => x is not null and not "null");
        return null;
    }

    private static string? Title(JsonElement schema) =>
        schema.TryGetProperty("title", out var t) && t.ValueKind == JsonValueKind.String ? t.GetString() : null;

    private static string Pascal(string name) => name.Length == 0 ? name : char.ToUpperInvariant(name[0]) + name[1..];
}
