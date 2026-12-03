using System;
using System.Diagnostics;
using System.Threading.Tasks;

using CluedIn.Core.Connectors;
using CluedIn.Core.Processing;

using Xunit;

namespace CluedIn.Connector.FileStorage.Common.Tests.Integration;

/// <summary>
/// A throttle request that an export sends through the event bus delays the connector's writes into that stream's cache table,
/// until the throttle duration after the request has passed. Writes of other streams and organizations are not delayed.
/// Needs INTEGRATIONTEST_STREAMCACHE, a base64 encoded SQL Server connection string.
/// </summary>
public sealed class StorageConnectorThrottleTests
{
    private const int WriteDelayMilliseconds = 2_000;
    private const int DurationMilliseconds = 30_000;

    // Well under the write delay, and well over what a write into a table that exists takes
    private static readonly TimeSpan NotDelayed = TimeSpan.FromMilliseconds(WriteDelayMilliseconds / 2);

    [Fact]
    public async Task StoreData_WhileItsStreamIsThrottled_WaitsForTheWriteDelay()
    {
        await using var harness = await CreateHarnessWithTableAsync();
        await harness.ReceiveThrottleRequestAsync(harness.OrganizationId, harness.StreamId);

        var (result, elapsed) = await StoreAndTimeAsync(harness);

        Assert.Equal(SaveResultState.Success, result.State);
        Assert.True(elapsed >= TimeSpan.FromMilliseconds(WriteDelayMilliseconds - 50), $"The write took {elapsed}, so it was not delayed.");
    }

    [Fact]
    public async Task StoreData_AfterTheThrottleDuration_IsNotDelayed()
    {
        await using var harness = await CreateHarnessWithTableAsync();
        await harness.ReceiveThrottleRequestAsync(harness.OrganizationId, harness.StreamId);
        harness.Now += TimeSpan.FromMilliseconds(DurationMilliseconds);

        var (result, elapsed) = await StoreAndTimeAsync(harness);

        Assert.Equal(SaveResultState.Success, result.State);
        Assert.True(elapsed < NotDelayed, $"The write took {elapsed}, so it was delayed.");
    }

    [Fact]
    public async Task StoreData_WhenAnotherStreamIsThrottled_IsNotDelayed()
    {
        await using var harness = await CreateHarnessWithTableAsync();
        await harness.ReceiveThrottleRequestAsync(harness.OrganizationId, Guid.NewGuid());

        var (result, elapsed) = await StoreAndTimeAsync(harness);

        Assert.Equal(SaveResultState.Success, result.State);
        Assert.True(elapsed < NotDelayed, $"The write took {elapsed}, so it was delayed.");
    }

    [Fact]
    public async Task StoreData_WhenTheSameStreamIdOfAnotherOrganizationIsThrottled_IsNotDelayed()
    {
        await using var harness = await CreateHarnessWithTableAsync();
        await harness.ReceiveThrottleRequestAsync(Guid.NewGuid(), harness.StreamId);

        var (result, elapsed) = await StoreAndTimeAsync(harness);

        Assert.Equal(SaveResultState.Success, result.State);
        Assert.True(elapsed < NotDelayed, $"The write took {elapsed}, so it was delayed.");
    }

    /// <summary>
    /// A harness whose cache table has been created by a first write, so that the timed writes don't include creating it.
    /// </summary>
    private static async Task<CacheWriteHarness> CreateHarnessWithTableAsync()
    {
        var harness = CacheWriteHarness.Create(
            softDelete: true,
            throttleWriteDelayMilliseconds: WriteDelayMilliseconds,
            throttleDurationMilliseconds: DurationMilliseconds);
        var result = await harness.StoreAsync(CacheWriteHarness.CreateEntity(Guid.NewGuid()));
        Assert.Equal(SaveResultState.Success, result.State);
        return harness;
    }

    private static async Task<(SaveResult Result, TimeSpan Elapsed)> StoreAndTimeAsync(CacheWriteHarness harness)
    {
        var stopwatch = Stopwatch.StartNew();
        var result = await harness.StoreAsync(CacheWriteHarness.CreateEntity(Guid.NewGuid()));
        stopwatch.Stop();
        return (result, stopwatch.Elapsed);
    }
}
