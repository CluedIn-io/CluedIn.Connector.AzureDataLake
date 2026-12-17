using System;
using System.Collections.Generic;
using System.Data;
using System.Threading;
using System.Threading.Tasks;

using CluedIn.Connector.FileStorage.Common.Connector;
using CluedIn.Core;
using CluedIn.Core.Data.Relational;
using CluedIn.Core.Streams;

using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;

namespace CluedIn.Connector.FileStorage.Common;

/// <summary>
/// Periodically removes the archived tables of streams from the stream cache database, except for the most recent one of each stream,
/// and all the tables of streams that no longer exist.
/// </summary>
internal class StreamCacheCleaner
{
    private const string LockName = "StreamCacheCleanup";
    private const int LockTimeoutInMilliseconds = 100;
    private static readonly TimeSpan _initialDelay = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan _interval = TimeSpan.FromDays(1);
    private static int _hasStarted;

    private readonly ILogger _logger;
    private readonly ApplicationContext _applicationContext;

    public StreamCacheCleaner(ILogger logger, ApplicationContext applicationContext)
    {
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _applicationContext = applicationContext ?? throw new ArgumentNullException(nameof(applicationContext));
    }

    public async Task RunAsync()
    {
        // The stream cache is shared by all the connectors, cleaning it up once per process is enough.
        if (Interlocked.Exchange(ref _hasStarted, 1) == 1)
        {
            return;
        }

        await Task.Delay(_initialDelay);
        while (true)
        {
            try
            {
                await CleanUpAsync();
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error cleaning up the stream cache tables. Next run in {Interval}.", _interval);
            }

            await Task.Delay(_interval);
        }
    }

    private async Task CleanUpAsync()
    {
        var connectionStrings = _applicationContext.System.ConnectionStrings;
        var connectionStringKey = StorageConfigurationConstants.StreamCacheConnectionStringKey;
        if (!connectionStrings.ConnectionStringExists(connectionStringKey))
        {
            _logger.LogDebug("Skipping clean up of stream cache tables because connection string {ConnectionStringKey} is not configured.", connectionStringKey);
            return;
        }

        var connectionString = connectionStrings.GetConnectionString(connectionStringKey);
        await using var lockConnection = new SqlConnection(connectionString);
        await lockConnection.OpenAsync();
        if (!await DistributedLockHelper.TryAcquireExclusiveSessionLock(lockConnection, LockName, LockTimeoutInMilliseconds))
        {
            _logger.LogDebug("Skipping clean up of stream cache tables because it is already running.");
            return;
        }

        try
        {
            var remover = new StreamCacheTableRemover(_logger, connectionString);

            // The tables are read before the streams, so that the stream of a table that has just been created is not seen as removed.
            var tableNames = await remover.GetTableNamesAsync();
            await CleanUpTablesAsync(
                remover,
                tableNames,
                () => StreamsHelper.GetAllStreamIdsAsync(_applicationContext),
                streamTables => IsStreamRemovedAsync(remover, streamTables),
                () => KeepAliveAsync(lockConnection));
        }
        finally
        {
            // a connection that was closed by an error has lost its lock
            if (lockConnection.State == ConnectionState.Open)
            {
                await DistributedLockHelper.ReleaseSessionLock(lockConnection, LockName);
            }
        }
    }

    /// <param name="isStreamRemovedAsync">Confirms that a stream that is not in the list of streams was removed, before its tables are.</param>
    /// <param name="keepAliveAsync">Called before each stream. Returns false when the lock of the clean up was lost.</param>
    internal async Task CleanUpTablesAsync(
        StreamCacheTableRemover remover,
        IReadOnlyList<string> tableNames,
        Func<Task<HashSet<Guid>>> getStreamIdsAsync,
        Func<StreamCacheTables, Task<bool>> isStreamRemovedAsync,
        Func<Task<bool>> keepAliveAsync)
    {
        var allStreamTables = StreamCacheTables.FromTableNames(tableNames);
        if (allStreamTables.Count == 0)
        {
            return;
        }

        var streamIds = await getStreamIdsAsync();

        // the tables of every stream would be removed, it is far more likely that the streams could not be read
        var canRemoveStreams = streamIds.Count > 0;
        if (!canRemoveStreams)
        {
            _logger.LogWarning("No streams were found. Skipping the removal of the stream cache tables of the streams that no longer exist.");
        }

        foreach (var streamTables in allStreamTables)
        {
            if (!await keepAliveAsync())
            {
                _logger.LogWarning("The lock of the clean up of stream cache tables was lost. Skipping the other streams until the next run.");
                return;
            }

            var streamExists = streamIds.Contains(streamTables.StreamId);
            if (!streamExists && !canRemoveStreams)
            {
                continue;
            }

            try
            {
                if (!streamExists && !await isStreamRemovedAsync(streamTables))
                {
                    continue;
                }

                await CleanUpStreamAsync(remover, streamTables, streamExists);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error cleaning up the stream cache tables of Stream '{StreamId}'.", streamTables.StreamId);
            }
        }
    }

    internal async Task CleanUpStreamAsync(StreamCacheTableRemover remover, StreamCacheTables streamTables, bool streamExists)
    {
        if (streamExists)
        {
            await remover.RemoveObsoleteTablesAsync(streamTables);
        }
        else
        {
            // the removal of the stream did not remove its tables, or not all of them
            _logger.LogInformation("Stream '{StreamId}' no longer exists. Removing all its stream cache tables.", streamTables.StreamId);
            await remover.RemoveAllTablesAsync(streamTables.StreamId);
        }
    }

    /// <summary>
    /// Looks the stream up again, in the organization of the export target that its rows were written for. That organization may have been
    /// left out of the list of streams.
    /// </summary>
    private async Task<bool> IsStreamRemovedAsync(StreamCacheTableRemover remover, StreamCacheTables streamTables)
    {
        var streamId = streamTables.StreamId;
        var tableNames = string.Join(", ", streamTables.TableNames);
        var providerDefinitionId = await remover.GetProviderDefinitionIdAsync(streamTables);
        if (providerDefinitionId == null)
        {
            _logger.LogWarning(
                "Stream '{StreamId}' was not found, but its stream cache tables have no row with an export target to confirm that it was removed. Keeping them. Please delete these tables, and their history tables, manually if the stream was removed: {TableNames}.",
                streamId,
                tableNames);
            return false;
        }

        // the system context reads the export targets of every organization, an organization's context only its own
        var providerDefinitionStore = _applicationContext.System.Organization.DataStores.GetDataStore<ProviderDefinition>();
        await using var systemContext = _applicationContext.System.CreateExecutionContext();
        var providerDefinition = await providerDefinitionStore.GetByIdAsync(systemContext, providerDefinitionId.Value);
        if (providerDefinition == null)
        {
            _logger.LogWarning(
                "Stream '{StreamId}' was not found, and neither was its export target '{ProviderDefinitionId}', to confirm that it was removed. Keeping its stream cache tables. Please delete these tables, and their history tables, manually if the stream was removed: {TableNames}.",
                streamId,
                providerDefinitionId,
                tableNames);
            return false;
        }

        var streamRepository = _applicationContext.Container.Resolve<IStreamRepository>();
        await using var executionContext = _applicationContext.CreateExecutionContext(providerDefinition.OrganizationId);
        if (await streamRepository.TryGetStreamEx(executionContext, streamId) != null)
        {
            _logger.LogWarning(
                "Stream '{StreamId}' was not in the list of streams but exists in organization '{OrganizationId}'. Keeping its stream cache tables.",
                streamId,
                providerDefinition.OrganizationId);
            return false;
        }

        return true;
    }

    /// <summary>
    /// Uses the connection that holds the lock, so that it is not closed as idle during a long run, which would release the lock.
    /// </summary>
    private static async Task<bool> KeepAliveAsync(SqlConnection lockConnection)
    {
        if (lockConnection.State != ConnectionState.Open)
        {
            return false;
        }

        await using var command = new SqlCommand("SELECT 1", lockConnection);
        _ = await command.ExecuteScalarAsync();
        return true;
    }
}
