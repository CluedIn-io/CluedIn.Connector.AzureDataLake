using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;

using CluedIn.Core.Events;

using Microsoft.Extensions.Logging;

namespace CluedIn.Connector.FileStorage.Common.Connector;

/// <summary>
/// Sent while a stream is exported, to slow down the writes into the stream's cache table on every host, so that the
/// export's read of the table gets more of the database. There is no reply.
/// </summary>
public class ThrottleStreamCacheRequestedEvent : RemoteEvent
{
    public Guid OrganizationId { get; set; }

    public Guid StreamId { get; set; }

    /// <summary>
    /// When the export asked. The writes are delayed until this time plus the throttle duration.
    /// </summary>
    public DateTimeOffset RequestedAt { get; set; }
}

/// <summary>
/// The writers' side: which streams are throttled, and until when.
/// </summary>
internal sealed class StreamCacheThrottle
{
    private readonly ConcurrentDictionary<(Guid OrganizationId, Guid StreamId), DateTimeOffset> _throttledUntil = new();
    private readonly ITimeProvider _timeProvider;
    private readonly TimeSpan _writeDelay;
    private readonly TimeSpan _duration;

    public StreamCacheThrottle(ITimeProvider timeProvider, TimeSpan writeDelay, TimeSpan duration)
    {
        _timeProvider = timeProvider ?? throw new ArgumentNullException(nameof(timeProvider));
        _writeDelay = writeDelay;
        _duration = duration;
    }

    public void Request(ThrottleStreamCacheRequestedEvent request)
    {
        if (_writeDelay <= TimeSpan.Zero || _duration <= TimeSpan.Zero)
        {
            return;
        }

        // A request that arrives late or out of order doesn't shorten the throttling of a newer one.
        var throttledUntil = request.RequestedAt + _duration;
        _ = _throttledUntil.AddOrUpdate(
            (request.OrganizationId, request.StreamId),
            throttledUntil,
            (_, current) => current > throttledUntil ? current : throttledUntil);

        // Every connector receives the requests of every exported stream, also of the streams it never writes to, so the
        // expired ones are removed here and not only when a write of their stream looks them up.
        RemoveExpired();
    }

    private void RemoveExpired()
    {
        var now = _timeProvider.GetUtcNow();
        foreach (var entry in _throttledUntil)
        {
            if (entry.Value <= now)
            {
                // Only removes the entry if no newer request has extended it meanwhile.
                _ = _throttledUntil.TryRemove(entry);
            }
        }
    }

    internal int Count => _throttledUntil.Count;

    public TimeSpan GetWriteDelay(Guid organizationId, Guid streamId)
    {
        var key = (organizationId, streamId);
        if (!_throttledUntil.TryGetValue(key, out var throttledUntil))
        {
            return TimeSpan.Zero;
        }

        if (_timeProvider.GetUtcNow() < throttledUntil)
        {
            return _writeDelay;
        }

        // Only removes the entry if no newer request has extended it meanwhile.
        _ = _throttledUntil.TryRemove(new KeyValuePair<(Guid, Guid), DateTimeOffset>(key, throttledUntil));
        return TimeSpan.Zero;
    }

    public async Task DelayWriteAsync(Guid organizationId, Guid streamId)
    {
        var delay = GetWriteDelay(organizationId, streamId);
        if (delay > TimeSpan.Zero)
        {
            await Task.Delay(delay);
        }
    }
}

/// <summary>
/// The export's side: sends <see cref="ThrottleStreamCacheRequestedEvent"/> right away and then at every interval, until
/// it is disposed.
/// </summary>
internal sealed class StreamCacheThrottleRequester : IAsyncDisposable
{
    /// <summary>
    /// The longest <see cref="DisposeAsync"/> waits for a request that is being published. A publish can't be cancelled, and
    /// the export, which still holds its connection and the stream's lock, doesn't wait on a stalled event bus.
    /// </summary>
    internal static readonly TimeSpan DefaultStopTimeout = TimeSpan.FromSeconds(5);

    private readonly CancellationTokenSource _stop = new();
    private readonly Task _requests;
    private readonly TimeSpan _stopTimeout;
    private bool _disposed;

    private StreamCacheThrottleRequester(Func<CancellationToken, Task> sendRequests, TimeSpan stopTimeout)
    {
        _stopTimeout = stopTimeout;

        // Not on the export's own flow, so that a slow event bus doesn't hold up the export.
        _requests = Task.Run(() => sendRequests(_stop.Token));
    }

    /// <param name="interval">Zero or less sends nothing.</param>
    /// <param name="stopTimeout">The longest <see cref="DisposeAsync"/> waits for a request that is being published,
    /// <see cref="DefaultStopTimeout"/> when not given.</param>
    public static StreamCacheThrottleRequester Start(
        ISystemEvents systemEvents,
        ITimeProvider timeProvider,
        ILogger logger,
        Guid organizationId,
        Guid streamId,
        TimeSpan interval,
        TimeSpan? stopTimeout = null)
    {
        if (interval <= TimeSpan.Zero)
        {
            return new StreamCacheThrottleRequester(_ => Task.CompletedTask, TimeSpan.Zero);
        }

        return new StreamCacheThrottleRequester(
            stop => SendRequestsUntilStoppedAsync(systemEvents, timeProvider, logger, organizationId, streamId, interval, stop),
            stopTimeout ?? DefaultStopTimeout);
    }

    private static async Task SendRequestsUntilStoppedAsync(
        ISystemEvents systemEvents,
        ITimeProvider timeProvider,
        ILogger logger,
        Guid organizationId,
        Guid streamId,
        TimeSpan interval,
        CancellationToken stop)
    {
        while (!stop.IsCancellationRequested)
        {
            // The next request is due an interval after this one started, not after it was published, so that a slow
            // publish doesn't leave a gap between the end of one throttle and the start of the next.
            var startedAt = Stopwatch.GetTimestamp();
            try
            {
                await systemEvents.PublishAsync(new ThrottleStreamCacheRequestedEvent
                {
                    OrganizationId = organizationId,
                    StreamId = streamId,
                    RequestedAt = timeProvider.GetUtcNow(),
                });
            }
            catch (Exception ex)
            {
                // The export doesn't depend on it, it only reads faster when the writers slow down.
                logger.LogWarning(ex, "Failed to ask the writers of stream {StreamId} to slow down during the export.", streamId);
            }

            var untilNext = interval - Stopwatch.GetElapsedTime(startedAt);
            if (untilNext <= TimeSpan.Zero)
            {
                continue;
            }

            try
            {
                await Task.Delay(untilNext, stop);
            }
            catch (OperationCanceledException)
            {
                return;
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        _stop.Cancel();

        // The requests task catches its own failures, so one that is left running when the wait times out is not unobserved.
        // It sends no more requests, as it checks the cancellation before each one.
        if (await Task.WhenAny(_requests, Task.Delay(_stopTimeout)) == _requests)
        {
            _stop.Dispose();
        }
    }
}
