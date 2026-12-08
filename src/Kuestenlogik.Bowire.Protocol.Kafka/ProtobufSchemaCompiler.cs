// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

extern alias pbnet;

using Google.Protobuf;
using Google.Protobuf.Reflection;
using PbNetFileSet = pbnet::Google.Protobuf.Reflection.FileDescriptorSet;
using PbNetFileSystem = pbnet::Google.Protobuf.Reflection.IFileSystem;

namespace Kuestenlogik.Bowire.Protocol.Kafka;

/// <summary>
/// #108: a Protobuf subject's schema, which the registry stores as
/// <c>.proto</c> text, compiled into descriptors a message can be built
/// from and read with.
/// </summary>
/// <remarks>
/// <para>
/// The registry gives a schema as a descriptor too
/// (<c>format=serialized</c>), parsed by the registry itself;
/// <see cref="Build"/> takes that, and is the way
/// <see cref="KafkaSchemaRegistry"/> goes first. Where a registry has no such
/// format, <see cref="Compile"/> parses the text with protobuf-net.Reflection.
/// Its parser is stricter than the registry's: it refuses the explicit
/// <c>map_entry</c> messages Confluent's .NET serializer writes for a map.
/// </para>
/// <para>
/// The subject's references arrive under their import names. The well-known
/// types (<c>google/protobuf/timestamp.proto</c> and the rest) need no
/// reference: Google.Protobuf carries them.
/// </para>
/// </remarks>
internal static class ProtobufSchemaCompiler
{
    private const string MainFile = "bowire-subject.proto";

    /// <summary>
    /// The file the schema text describes. A <see cref="FormatException"/>
    /// says what does not compile, with its line.
    /// </summary>
    /// <param name="schema">The subject's <c>.proto</c> text.</param>
    /// <param name="imports">Its references: import name to <c>.proto</c> text.</param>
    public static FileDescriptor Compile(string schema, IReadOnlyDictionary<string, string>? imports = null)
    {
        ArgumentNullException.ThrowIfNull(schema);
        var files = new Dictionary<string, string>(StringComparer.Ordinal) { [MainFile] = schema };
        foreach (var (name, text) in imports ?? new Dictionary<string, string>())
            files.TryAdd(name, text);

        var set = new PbNetFileSet { FileSystem = new InMemoryFiles(files) };
        set.AddImportPath(string.Empty);
        if (!set.Add(MainFile, includeInOutput: true))
            throw new FormatException("The topic's Protobuf schema cannot be read.");
        set.Process();
        var errors = set.GetErrors().Where(e => e.IsError).ToList();
        if (errors.Count > 0)
        {
            throw new FormatException("The topic's Protobuf schema does not compile: "
                + string.Join("; ", errors.Select(e => $"{e.File}:{e.LineNumber}: {e.Message}")));
        }

        using var bytes = new MemoryStream();
        ProtoBuf.Serializer.Serialize(bytes, set);
        return BuildAll(FileDescriptorSet.Parser.ParseFrom(bytes.ToArray()).File);
    }

    /// <summary>
    /// The file a descriptor the registry gave describes. A
    /// <see cref="FormatException"/> says what does not build.
    /// </summary>
    /// <param name="schema">The subject's descriptor.</param>
    /// <param name="imports">Its references: import name to descriptor.</param>
    public static FileDescriptor Build(FileDescriptorProto schema, IReadOnlyDictionary<string, FileDescriptorProto>? imports = null)
    {
        ArgumentNullException.ThrowIfNull(schema);
        var files = new Dictionary<string, FileDescriptorProto>(StringComparer.Ordinal);
        foreach (var (name, proto) in imports ?? new Dictionary<string, FileDescriptorProto>())
        {
            var named = proto.Clone();
            named.Name = name;
            files[name] = named;
        }
        var main = schema.Clone();
        main.Name = MainFile;
        files[MainFile] = main;

        // The well-known types a file imports without a reference.
        var pending = new Queue<FileDescriptorProto>(files.Values);
        while (pending.TryDequeue(out var proto))
        {
            foreach (var dependency in proto.Dependency)
            {
                if (files.ContainsKey(dependency) || !s_wellKnown.TryGetValue(dependency, out var wellKnown)) continue;
                var known = FileDescriptorProto.Parser.ParseFrom(wellKnown.SerializedData);
                files[dependency] = known;
                pending.Enqueue(known);
            }
        }
        return BuildAll(files.Values);
    }

    /// <summary>The well-known files, by import name.</summary>
    private static readonly Dictionary<string, FileDescriptor> s_wellKnown = new[]
    {
        Google.Protobuf.WellKnownTypes.AnyReflection.Descriptor,
        Google.Protobuf.WellKnownTypes.ApiReflection.Descriptor,
        Google.Protobuf.WellKnownTypes.DurationReflection.Descriptor,
        Google.Protobuf.WellKnownTypes.EmptyReflection.Descriptor,
        Google.Protobuf.WellKnownTypes.FieldMaskReflection.Descriptor,
        Google.Protobuf.WellKnownTypes.SourceContextReflection.Descriptor,
        Google.Protobuf.WellKnownTypes.StructReflection.Descriptor,
        Google.Protobuf.WellKnownTypes.TimestampReflection.Descriptor,
        Google.Protobuf.WellKnownTypes.TypeReflection.Descriptor,
        Google.Protobuf.WellKnownTypes.WrappersReflection.Descriptor,
        DescriptorReflection.Descriptor,
    }.ToDictionary(f => f.Name, StringComparer.Ordinal);

    private static FileDescriptor BuildAll(IEnumerable<FileDescriptorProto> protos)
    {
        // Dependencies first: BuildFromByteStrings resolves each file's
        // imports against the files before it.
        var byName = protos.ToDictionary(p => p.Name, StringComparer.Ordinal);
        var ordered = new List<FileDescriptorProto>(byName.Count);
        var visited = new HashSet<string>(StringComparer.Ordinal);
        void Visit(string name)
        {
            if (!visited.Add(name) || !byName.TryGetValue(name, out var proto)) return;
            foreach (var dependency in proto.Dependency) Visit(dependency);
            ordered.Add(proto);
        }
        foreach (var name in byName.Keys) Visit(name);

        try
        {
            return FileDescriptor.BuildFromByteStrings(ordered.Select(p => p.ToByteString()))
                .Single(f => f.Name == MainFile);
        }
        catch (ArgumentException ex)
        {
            throw new FormatException("The topic's Protobuf schema cannot be built: " + ex.Message, ex);
        }
    }

    private sealed class InMemoryFiles(Dictionary<string, string> files) : PbNetFileSystem
    {
        public bool Exists(string path) => files.ContainsKey(path);

        public TextReader? OpenText(string path) => files.TryGetValue(path, out var text) ? new StringReader(text) : null;
    }
}
