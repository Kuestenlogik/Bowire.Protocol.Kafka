// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Threading.Channels;
using Confluent.Kafka;
using Kuestenlogik.Bowire;

namespace Kuestenlogik.Bowire.Protocol.Kafka;

/// <summary>
/// #106: a consumer on one topic, in place once it has its partitions.
/// When the partitions are assigned, each one starts at its high watermark
/// from that moment. So every message produced after <see cref="StartAsync"/>
/// returns is delivered, however long the group join took, and nothing
/// older is.
/// </summary>
/// <remarks>
/// librdkafka runs the assignment handler inside <c>Consume</c>, so one
/// long-running loop owns the consumer: it joins the group, reads, and
/// hands each message to a channel as the envelope
/// <see cref="BowireKafkaProtocol.InvokeStreamAsync"/> yields.
/// </remarks>
internal sealed class KafkaConsumeSubscription : IBowireStreamSubscription
{
    private readonly IConsumer<byte[]?, byte[]> _consumer;
    private readonly KafkaSchemaRegistry? _registry;
    private readonly TimeSpan _watermarkTimeout;
    private readonly Channel<string> _frames =
        Channel.CreateUnbounded<string>(new UnboundedChannelOptions { SingleReader = true, SingleWriter = true });
    private readonly TaskCompletionSource _assigned = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly CancellationTokenSource _stop = new();
    private Task _loop = Task.CompletedTask;
    private int _disposed;

    private KafkaConsumeSubscription(ConsumerConfig config, KafkaSchemaRegistry? registry)
    {
        _registry = registry;
        _watermarkTimeout = TimeSpan.FromMilliseconds(config.SocketTimeoutMs ?? 60_000);
        _consumer = new ConsumerBuilder<byte[]?, byte[]>(config)
            .SetPartitionsAssignedHandler(AtHighWatermarks)
            .Build();
    }

    /// <summary>
    /// Subscribe to <paramref name="topic"/> and return once the consumer
    /// has its partitions. The subscription owns <paramref name="registry"/>.
    /// </summary>
    internal static async Task<KafkaConsumeSubscription> StartAsync(
        ConsumerConfig config, string topic, KafkaSchemaRegistry? registry, CancellationToken ct)
    {
        KafkaConsumeSubscription subscription;
        try
        {
            subscription = new KafkaConsumeSubscription(config, registry);
        }
        catch
        {
            registry?.Dispose();
            throw;
        }
        try
        {
            subscription._consumer.Subscribe(topic);
            subscription._loop = Task.Factory.StartNew(
                subscription.Run, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

            // The loop ending first means it failed before the assignment:
            // awaiting it surfaces why.
            var first = await Task.WhenAny(subscription._assigned.Task, subscription._loop).WaitAsync(ct).ConfigureAwait(false);
            await first.ConfigureAwait(false);
            if (first == subscription._loop)
                throw new InvalidOperationException($"The consumer on '{topic}' stopped before it was assigned partitions.");
            return subscription;
        }
        catch
        {
            await subscription.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public IAsyncEnumerable<string> ReadFramesAsync(CancellationToken ct = default) => _frames.Reader.ReadAllAsync(ct);

    private IEnumerable<TopicPartitionOffset> AtHighWatermarks(IConsumer<byte[]?, byte[]> consumer, List<TopicPartition> partitions)
    {
        var offsets = partitions
            .Select(p => new TopicPartitionOffset(p, consumer.QueryWatermarkOffsets(p, _watermarkTimeout).High))
            .ToList();
        _assigned.TrySetResult();
        return offsets;
    }

    private void Run()
    {
        try
        {
            while (!_stop.IsCancellationRequested)
            {
                ConsumeResult<byte[]?, byte[]>? result;
                try
                {
                    result = _consumer.Consume(_stop.Token);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (ConsumeException) when (_assigned.Task.IsCompleted)
                {
                    // A broken stream ends quietly, as it always has; before
                    // the assignment the exception tells StartAsync why.
                    break;
                }

                if (result?.Message is null) continue;
                _frames.Writer.TryWrite(BowireKafkaProtocol.BuildEnvelopeAsync(result, _registry).GetAwaiter().GetResult());
            }
        }
        finally
        {
            _frames.Writer.TryComplete();
            try
            {
                _consumer.Close();
            }
            catch (KafkaException)
            {
                // Leaving the group is best-effort: the group is a throwaway.
            }
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
        await _stop.CancelAsync().ConfigureAwait(false);
        try
        {
            await _loop.ConfigureAwait(false);
        }
        catch (KafkaException)
        {
            // Already reported to StartAsync where it mattered.
        }
        _consumer.Dispose();
        _registry?.Dispose();
        _stop.Dispose();
    }
}
