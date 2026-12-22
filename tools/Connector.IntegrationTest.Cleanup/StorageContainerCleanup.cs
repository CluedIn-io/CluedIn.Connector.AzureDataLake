using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using Azure.Storage.Files.DataLake;

namespace CluedIn.Connector.IntegrationTest.Cleanup;

/// <summary>
/// Deletes the containers (file systems) that the integration tests leave in their storage account. The tests name them all
/// xunit-fs-..., and only those are deleted.
/// </summary>
internal sealed class StorageContainerCleanup
{
    internal const string TestContainerPrefix = "xunit-fs-";

    private const int DeleteConcurrency = 16;

    private readonly IContainerStore _store;
    private readonly TextWriter _output;

    public StorageContainerCleanup(IContainerStore store, TextWriter output)
    {
        _store = store;
        _output = output;
    }

    /// <returns>How many containers could not be deleted.</returns>
    public async Task<int> RunAsync(bool dryRun, CancellationToken cancellationToken = default)
    {
        // The prefix is filtered by the service, and checked again here before anything is deleted
        var names = new List<string>();
        await foreach (var name in _store.GetContainerNamesAsync(TestContainerPrefix, cancellationToken))
        {
            if (name.StartsWith(TestContainerPrefix, StringComparison.Ordinal))
            {
                names.Add(name);
            }
        }

        _output.WriteLine($"{names.Count} container(s) start with '{TestContainerPrefix}' in storage account '{_store.AccountName}'.");

        if (dryRun)
        {
            foreach (var name in names.Take(20))
            {
                _output.WriteLine($"  would delete {name}");
            }

            return 0;
        }

        var failures = new ConcurrentBag<string>();
        await Parallel.ForEachAsync(
            names,
            new ParallelOptions { MaxDegreeOfParallelism = DeleteConcurrency, CancellationToken = cancellationToken },
            async (name, token) =>
            {
                try
                {
                    await _store.DeleteContainerAsync(name, token);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    failures.Add(name);
                    _output.WriteLine($"  unable to delete {name}: {ex.Message}");
                }
            });

        _output.WriteLine($"Deleted {names.Count - failures.Count} container(s).");
        return failures.Count;
    }
}

internal interface IContainerStore
{
    string AccountName { get; }

    IAsyncEnumerable<string> GetContainerNamesAsync(string prefix, CancellationToken cancellationToken);

    /// <summary>
    /// Deletes a container. One that is already gone is fine.
    /// </summary>
    Task DeleteContainerAsync(string name, CancellationToken cancellationToken);
}

internal sealed class DataLakeContainerStore : IContainerStore
{
    private readonly DataLakeServiceClient _client;

    public DataLakeContainerStore(DataLakeServiceClient client)
    {
        _client = client;
    }

    public string AccountName => _client.AccountName;

    public async IAsyncEnumerable<string> GetContainerNamesAsync(
        string prefix,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
    {
        await foreach (var fileSystem in _client.GetFileSystemsAsync(prefix: prefix, cancellationToken: cancellationToken))
        {
            yield return fileSystem.Name;
        }
    }

    public Task DeleteContainerAsync(string name, CancellationToken cancellationToken)
    {
        return _client.GetFileSystemClient(name).DeleteIfExistsAsync(cancellationToken: cancellationToken);
    }
}
