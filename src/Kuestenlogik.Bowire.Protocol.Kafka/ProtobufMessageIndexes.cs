// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using Google.Protobuf.Reflection;

namespace Kuestenlogik.Bowire.Protocol.Kafka;

/// <summary>
/// #108: the message-index array of Confluent's Protobuf wire format. It
/// follows the schema id and names the message within the file: the first
/// index a top-level message, each further one a message nested in the one
/// before. Every number is a zig-zag varint, the count first; the common
/// case, the file's first message, is the single byte <c>0</c>.
/// </summary>
internal static class ProtobufMessageIndexes
{
    /// <summary>The indexes of <paramref name="message"/> within its file, outermost first.</summary>
    public static IReadOnlyList<int> Of(MessageDescriptor message)
    {
        var path = new List<int>();
        for (var current = message; current is not null; current = current.ContainingType)
        {
            var siblings = current.ContainingType?.NestedTypes ?? current.File.MessageTypes;
            path.Add(siblings.ToList().IndexOf(current));
        }
        path.Reverse();
        return path;
    }

    /// <summary>The message <paramref name="indexes"/> name in <paramref name="file"/>.</summary>
    /// <exception cref="FormatException">An index that names no message.</exception>
    public static MessageDescriptor Resolve(FileDescriptor file, IReadOnlyList<int> indexes)
    {
        IList<MessageDescriptor> candidates = file.MessageTypes;
        MessageDescriptor? message = null;
        foreach (var index in indexes)
        {
            if (index < 0 || index >= candidates.Count)
                throw new FormatException($"Message index {index} names no message in the schema.");
            message = candidates[index];
            candidates = message.NestedTypes;
        }
        return message ?? throw new FormatException("The schema has no message.");
    }

    /// <summary>Write the indexes after the schema id.</summary>
    public static void Write(Stream stream, IReadOnlyList<int> indexes)
    {
        if (indexes is [0])
        {
            stream.WriteByte(0);
            return;
        }
        WriteZigZag(stream, indexes.Count);
        foreach (var index in indexes) WriteZigZag(stream, index);
    }

    /// <summary>Read the indexes from <paramref name="body"/>; returns them and the bytes they took.</summary>
    /// <exception cref="FormatException">Bytes that are not an index array.</exception>
    public static (IReadOnlyList<int> Indexes, int Length) Read(ReadOnlySpan<byte> body)
    {
        var offset = 0;
        var count = ReadZigZag(body, ref offset);
        if (count == 0) return ([0], offset);
        if (count < 0 || count > 64) throw new FormatException($"A message-index count of {count} is not valid.");
        var indexes = new int[count];
        for (var i = 0; i < count; i++) indexes[i] = ReadZigZag(body, ref offset);
        return (indexes, offset);
    }

    private static void WriteZigZag(Stream stream, int value)
    {
        var encoded = (uint)((value << 1) ^ (value >> 31));
        while (encoded >= 0x80)
        {
            stream.WriteByte((byte)(encoded | 0x80));
            encoded >>= 7;
        }
        stream.WriteByte((byte)encoded);
    }

    private static int ReadZigZag(ReadOnlySpan<byte> body, ref int offset)
    {
        uint result = 0;
        for (var shift = 0; shift < 35; shift += 7)
        {
            if (offset >= body.Length) throw new FormatException("The message-index array ends early.");
            var b = body[offset++];
            result |= (uint)(b & 0x7F) << shift;
            if ((b & 0x80) == 0) return (int)(result >> 1) ^ -(int)(result & 1);
        }
        throw new FormatException("A message index is longer than a varint can be.");
    }
}
