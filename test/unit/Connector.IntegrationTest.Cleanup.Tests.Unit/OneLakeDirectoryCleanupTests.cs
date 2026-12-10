using System;
using System.Collections.Generic;
using System.IO;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;

using Xunit;

namespace CluedIn.Connector.IntegrationTest.Cleanup.Tests.Unit;

public class OneLakeDirectoryCleanupTests
{
    private const string Directory = "TestLakehouse.Lakehouse/Tables";

    [Fact]
    public async Task RunAsync_DeletesEverythingUnderTheDirectory()
    {
        var store = new FakeDirectoryStore(
            new OneLakePath($"{Directory}/xunit_table", true),
            new OneLakePath($"{Directory}/pipeline_load_history", true),
            new OneLakePath($"{Directory}/a_file.json", false));

        var failures = await new OneLakeDirectoryCleanup(store, new StringWriter()).RunAsync(Directory, dryRun: false);

        Assert.Equal(0, failures);
        Assert.Equal(Directory, store.ListedDirectory);
        Assert.Equal(store.Children, store.Deleted);
    }

    [Fact]
    public async Task RunAsync_WithDirectoriesOnly_KeepsTheFiles()
    {
        var table = new OneLakePath("Db.MountedRelationalDatabase/Files/LandingZone/xunit_table", true);
        var store = new FakeDirectoryStore(table, new OneLakePath("Db.MountedRelationalDatabase/Files/LandingZone/_partnerEvents.json", false));
        var output = new StringWriter();

        var failures = await new OneLakeDirectoryCleanup(store, output).RunAsync("Db.MountedRelationalDatabase/Files/LandingZone", dryRun: false, directoriesOnly: true);

        Assert.Equal(0, failures);
        Assert.Equal(new[] { table }, store.Deleted);
        Assert.Contains("keeping the file Db.MountedRelationalDatabase/Files/LandingZone/_partnerEvents.json", output.ToString());
    }

    [Fact]
    public async Task RunAsync_WithADryRun_DeletesNothing()
    {
        var store = new FakeDirectoryStore(new OneLakePath($"{Directory}/xunit_table", true));
        var output = new StringWriter();

        var failures = await new OneLakeDirectoryCleanup(store, output).RunAsync(Directory, dryRun: true);

        Assert.Equal(0, failures);
        Assert.Empty(store.Deleted);
        Assert.Contains($"1 item(s) under '{Directory}' in workspace 'Integration-Test'.", output.ToString());
        Assert.Contains($"would delete {Directory}/xunit_table", output.ToString());
    }

    [Theory]
    [InlineData("TestLakehouse.Lakehouse/Files/x")]
    [InlineData("TestLakehouse.Lakehouse/TablesX/x")]
    [InlineData("TestLakehouse.Lakehouse/Tables/")]
    [InlineData("TestLakehouse.Lakehouse")]
    public async Task RunAsync_WhenAPathIsNotUnderTheDirectory_DeletesNothing(string path)
    {
        var store = new FakeDirectoryStore(new OneLakePath($"{Directory}/xunit_table", true), new OneLakePath(path, true));

        await Assert.ThrowsAsync<InvalidOperationException>(() => new OneLakeDirectoryCleanup(store, new StringWriter()).RunAsync(Directory, dryRun: false));

        Assert.Empty(store.Deleted);
    }

    [Fact]
    public async Task RunAsync_WhenADeleteFails_DeletesTheOthersAndReportsTheFailure()
    {
        var locked = new OneLakePath($"{Directory}/locked", true);
        var store = new FakeDirectoryStore(new OneLakePath($"{Directory}/a", true), locked, new OneLakePath($"{Directory}/b", false)) { FailOn = locked };
        var output = new StringWriter();

        var failures = await new OneLakeDirectoryCleanup(store, output).RunAsync(Directory, dryRun: false);

        Assert.Equal(1, failures);
        Assert.Equal(new[] { new OneLakePath($"{Directory}/a", true), new OneLakePath($"{Directory}/b", false) }, store.Deleted);
        Assert.Contains($"unable to delete {Directory}/locked: forbidden", output.ToString());
    }

    private sealed class FakeDirectoryStore : IDirectoryStore
    {
        public FakeDirectoryStore(params OneLakePath[] children)
        {
            Children = children;
        }

        public string WorkspaceName => "Integration-Test";

        public IReadOnlyList<OneLakePath> Children { get; }

        public string ListedDirectory { get; private set; }

        public OneLakePath? FailOn { get; init; }

        public List<OneLakePath> Deleted { get; } = new();

        public async IAsyncEnumerable<OneLakePath> GetChildPathsAsync(string directory, [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            ListedDirectory = directory;
            foreach (var child in Children)
            {
                await Task.Yield();
                yield return child;
            }
        }

        public Task DeleteAsync(OneLakePath path, CancellationToken cancellationToken)
        {
            if (path == FailOn)
            {
                throw new InvalidOperationException("forbidden");
            }

            Deleted.Add(path);
            return Task.CompletedTask;
        }
    }
}
