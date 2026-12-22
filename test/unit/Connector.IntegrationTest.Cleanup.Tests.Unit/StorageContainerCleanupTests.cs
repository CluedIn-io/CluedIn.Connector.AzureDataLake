using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;

using Xunit;

namespace CluedIn.Connector.IntegrationTest.Cleanup.Tests.Unit;

public class StorageContainerCleanupTests
{
    [Fact]
    public async Task RunAsync_DeletesOnlyTheContainersOfTheTests()
    {
        // The fake returns everything, like a service that did not filter by the prefix
        var store = new FakeContainerStore("xunit-fs-1", "xunit-fs-2", "xunit-other", "XUNIT-FS-3", "production");

        var failures = await new StorageContainerCleanup(store, new StringWriter()).RunAsync(dryRun: false);

        Assert.Equal(0, failures);
        Assert.Equal("xunit-fs-", store.ListedPrefix);
        Assert.Equal(new[] { "xunit-fs-1", "xunit-fs-2" }, store.Deleted.OrderBy(name => name, StringComparer.Ordinal));
    }

    [Fact]
    public async Task RunAsync_WithADryRun_DeletesNothing()
    {
        var store = new FakeContainerStore("xunit-fs-1");
        var output = new StringWriter();

        var failures = await new StorageContainerCleanup(store, output).RunAsync(dryRun: true);

        Assert.Equal(0, failures);
        Assert.Empty(store.Deleted);
        Assert.Contains("1 container(s) start with 'xunit-fs-' in storage account 'account'", output.ToString());
        Assert.Contains("would delete xunit-fs-1", output.ToString());
    }

    [Fact]
    public async Task RunAsync_WhenADeleteFails_DeletesTheOthersAndReportsTheFailure()
    {
        var store = new FakeContainerStore("xunit-fs-1", "xunit-fs-locked", "xunit-fs-3") { FailOn = "xunit-fs-locked" };
        var output = new StringWriter();

        var failures = await new StorageContainerCleanup(store, output).RunAsync(dryRun: false);

        Assert.Equal(1, failures);
        Assert.Equal(new[] { "xunit-fs-1", "xunit-fs-3" }, store.Deleted.OrderBy(name => name, StringComparer.Ordinal));
        Assert.Contains("unable to delete xunit-fs-locked: lease", output.ToString());
        Assert.Contains("Deleted 2 container(s).", output.ToString());
    }

    private sealed class FakeContainerStore : IContainerStore
    {
        private readonly string[] _names;

        public FakeContainerStore(params string[] names)
        {
            _names = names;
        }

        public string AccountName => "account";

        public string ListedPrefix { get; private set; }

        public string FailOn { get; init; }

        public ConcurrentBag<string> Deleted { get; } = new();

        public async IAsyncEnumerable<string> GetContainerNamesAsync(string prefix, [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            ListedPrefix = prefix;
            foreach (var name in _names)
            {
                await Task.Yield();
                yield return name;
            }
        }

        public Task DeleteContainerAsync(string name, CancellationToken cancellationToken)
        {
            if (name == FailOn)
            {
                throw new InvalidOperationException("lease");
            }

            Deleted.Add(name);
            return Task.CompletedTask;
        }
    }
}
