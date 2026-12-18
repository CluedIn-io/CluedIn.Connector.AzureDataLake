using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;

using Azure;
using Azure.Storage.Files.DataLake;

namespace CluedIn.Connector.IntegrationTest.Cleanup;

/// <summary>
/// Deletes everything directly under a directory of a OneLake item, like Tables or Files of the lakehouse of the OneLake
/// integration tests, or the landing zone of the mirrored database of the Open Mirroring integration tests. All of it is deleted,
/// not only what the tests named xunit: the items belong to the integration tests. A shortcut is deleted as a shortcut, and what
/// it points to is not deleted, as only the paths directly under the directory are deleted and never one inside them.
/// </summary>
internal sealed class OneLakeDirectoryCleanup
{
    private readonly IDirectoryStore _store;
    private readonly TextWriter _output;

    public OneLakeDirectoryCleanup(IDirectoryStore store, TextWriter output)
    {
        _store = store;
        _output = output;
    }

    /// <param name="item">The item in the workspace, like MyLakehouse.Lakehouse.</param>
    /// <param name="itemDirectory">The directory in the item, like Tables. It is not deleted itself.</param>
    /// <returns>How many items could not be deleted.</returns>
    public async Task<int> RunAsync(string item, string itemDirectory, bool dryRun, CancellationToken cancellationToken = default)
    {
        // A directory that is not there has nothing to delete, but an item or a workspace that is not there is a wrong variable, which
        // would otherwise clean nothing every night without a failure
        if (!await _store.ExistsAsync(item, cancellationToken))
        {
            throw new InvalidOperationException($"'{item}' was not found in workspace '{_store.WorkspaceName}'.");
        }

        var directory = $"{item}/{itemDirectory}";
        var children = new List<OneLakePath>();
        await foreach (var child in _store.GetChildPathsAsync(directory, cancellationToken))
        {
            // What is deleted is directly under the directory, and nothing else
            var name = child.Path.StartsWith($"{directory}/", StringComparison.Ordinal) ? child.Path[(directory.Length + 1)..] : string.Empty;
            if (name.Length == 0 || name.Contains('/'))
            {
                throw new InvalidOperationException($"Refusing to delete '{child.Path}', it is not directly under '{directory}'.");
            }

            children.Add(child);
        }

        _output.WriteLine($"{children.Count} item(s) under '{directory}' in workspace '{_store.WorkspaceName}'.");

        var deleted = 0;
        var failures = 0;
        foreach (var child in children)
        {
            if (dryRun)
            {
                _output.WriteLine($"  would delete {child.Path}");
                continue;
            }

            try
            {
                await _store.DeleteAsync(child, cancellationToken);
                _output.WriteLine($"  deleted {child.Path}");
                deleted++;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                failures++;
                _output.WriteLine($"  unable to delete {child.Path}: {ex.Message}");
            }
        }

        _output.WriteLine($"Deleted {deleted} item(s).");
        return failures;
    }
}

internal readonly record struct OneLakePath(string Path, bool IsDirectory);

internal interface IDirectoryStore
{
    string WorkspaceName { get; }

    /// <summary>
    /// Whether the path, like an item, is in the workspace. False when the workspace is not there either.
    /// </summary>
    Task<bool> ExistsAsync(string path, CancellationToken cancellationToken);

    /// <summary>
    /// The paths directly under the directory (with the directory in them), or none when the directory is not there.
    /// </summary>
    IAsyncEnumerable<OneLakePath> GetChildPathsAsync(string directory, CancellationToken cancellationToken);

    /// <summary>
    /// Deletes a path, and everything under it when it is a directory. One that is already gone is fine.
    /// </summary>
    Task DeleteAsync(OneLakePath path, CancellationToken cancellationToken);
}

/// <summary>
/// A OneLake workspace, through its ADLS Gen2 (DFS) endpoint: the workspace is the file system.
/// </summary>
internal sealed class DataLakeDirectoryStore : IDirectoryStore
{
    private readonly DataLakeFileSystemClient _workspace;

    public DataLakeDirectoryStore(DataLakeFileSystemClient workspace)
    {
        _workspace = workspace;
    }

    public string WorkspaceName => _workspace.Name;

    // OneLake refuses to get the properties of an item (OperationNotAllowedOnThePath), but lists what is in it
    public async Task<bool> ExistsAsync(string path, CancellationToken cancellationToken)
    {
        try
        {
            await using var paths = _workspace.GetPathsAsync(path, recursive: false, cancellationToken: cancellationToken).GetAsyncEnumerator(cancellationToken);
            await paths.MoveNextAsync();
            return true;
        }
        catch (RequestFailedException ex) when (ex.Status == 404)
        {
            return false;
        }
    }

    public async IAsyncEnumerable<OneLakePath> GetChildPathsAsync(
        string directory,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var paths = _workspace.GetPathsAsync(directory, recursive: false, cancellationToken: cancellationToken).GetAsyncEnumerator(cancellationToken);
        try
        {
            while (true)
            {
                try
                {
                    if (!await paths.MoveNextAsync())
                    {
                        yield break;
                    }
                }
                catch (RequestFailedException ex) when (ex.Status == 404)
                {
                    yield break;
                }

                yield return new OneLakePath(paths.Current.Name, paths.Current.IsDirectory == true);
            }
        }
        finally
        {
            await paths.DisposeAsync();
        }
    }

    public Task DeleteAsync(OneLakePath path, CancellationToken cancellationToken)
    {
        if (path.IsDirectory)
        {
            return _workspace.GetDirectoryClient(path.Path).DeleteIfExistsAsync(cancellationToken: cancellationToken);
        }

        return _workspace.GetFileClient(path.Path).DeleteIfExistsAsync(cancellationToken: cancellationToken);
    }
}
