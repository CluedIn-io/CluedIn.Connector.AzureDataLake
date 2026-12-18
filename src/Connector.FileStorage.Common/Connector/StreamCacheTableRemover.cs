using System;
using System.Collections.Generic;
using System.Data;
using System.Linq;
using System.Threading.Tasks;
using System.Transactions;

using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;

using IsolationLevel = System.Data.IsolationLevel;

namespace CluedIn.Connector.FileStorage.Common.Connector;

/// <summary>
/// Removes tables of streams from the stream cache database. The data of a table that cannot be removed is truncated.
/// </summary>
internal class StreamCacheTableRemover
{
    private const int RemoveTableLockTimeoutInMilliseconds = 100;

    private readonly ILogger _logger;
    private readonly string _connectionString;

    public StreamCacheTableRemover(ILogger logger, string connectionString)
    {
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _connectionString = connectionString ?? throw new ArgumentNullException(nameof(connectionString));
    }

    /// <summary>
    /// Gets the names of the tables in the dbo schema of the stream cache database, history tables included. Only tables of that
    /// schema are removed.
    /// </summary>
    public async Task<IReadOnlyList<string>> GetTableNamesAsync()
    {
        using var suppressScope = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        return await GetTableNamesAsync(connection, streamId: null);
    }

    /// <summary>
    /// Removes all the tables of a stream, including its export history.
    /// </summary>
    public Task RemoveAllTablesAsync(Guid streamId)
    {
        return RunWithLockAsync(streamId, async connection =>
        {
            var tableNames = await GetTableNamesAsync(connection, streamId);
            var streamTables = StreamCacheTables.FromTableNames(tableNames).SingleOrDefault(tables => tables.StreamId == streamId);
            if (streamTables != null)
            {
                await DropOrTruncateCacheTablesAsync(connection, streamId, streamTables.TableNames);
            }
        });
    }

    /// <summary>
    /// Removes the archived tables of a stream, except for the most recent one.
    /// </summary>
    public async Task RemoveObsoleteTablesAsync(StreamCacheTables streamTables)
    {
        var obsoleteTableNames = streamTables.ObsoleteTableNames;
        if (obsoleteTableNames.Count == 0)
        {
            return;
        }

        await RunWithLockAsync(streamTables.StreamId, connection => DropOrTruncateCacheTablesAsync(connection, streamTables.StreamId, obsoleteTableNames));
    }

    /// <summary>
    /// Reads the export target of the stream from a row of its tables: the current table first, then the archives newest first, then
    /// their history tables.
    /// </summary>
    /// <returns>Null when no table has a row with one, as the tables were truncated or only the export history is left.</returns>
    public async Task<Guid?> GetProviderDefinitionIdAsync(StreamCacheTables streamTables)
    {
        var prefix = CacheTableHelper.GetCacheTableName(streamTables.StreamId);
        var archivedTableNames = streamTables.ArchivedTableNames.ToList();
        var tableNames = streamTables.TableNames
            .OrderBy(tableName => tableName == prefix ? -1 : archivedTableNames.Contains(tableName) ? archivedTableNames.IndexOf(tableName) : archivedTableNames.Count)
            .ToList();
        var historyTableNames = tableNames.Select(tableName => $"{prefix}_History{tableName[prefix.Length..]}");

        using var suppressScope = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        foreach (var tableName in tableNames.Concat(historyTableNames))
        {
            var table = QuoteTableName(tableName);

            // the export history table has no such column, and a history table may not exist. A missing column fails the whole batch
            // when it is compiled, whatever the IF, so the query is run on its own.
            var select = $"SELECT TOP 1 [ProviderDefinitionId] FROM {table} WHERE [ProviderDefinitionId] IS NOT NULL";
            var sql = $"IF COL_LENGTH(N'{table.Replace("'", "''")}', N'ProviderDefinitionId') IS NOT NULL EXEC (N'{select.Replace("'", "''")}');";
            await using var command = new SqlCommand(sql, connection)
            {
                CommandType = CommandType.Text
            };
            var value = await command.ExecuteScalarAsync();
            if (value is Guid providerDefinitionId)
            {
                return providerDefinitionId;
            }

            if (value is string text && Guid.TryParse(text, out providerDefinitionId))
            {
                return providerDefinitionId;
            }
        }

        return null;
    }

    private async Task RunWithLockAsync(Guid streamId, Func<SqlConnection, Task> action)
    {
        // the tables are removed in transactions of their own, not in one that the caller may have
        using var suppressScope = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();

        // a lock of the session, because each table is removed in a transaction of its own
        var lockName = $"RemoveTable_{streamId}";
        if (!await DistributedLockHelper.TryAcquireExclusiveSessionLock(connection, lockName, RemoveTableLockTimeoutInMilliseconds))
        {
            _logger.LogInformation("Unable to acquire lock to remove table for Stream '{StreamId}'. Skipping removal, the next daily clean up removes the tables instead.", streamId);
            return;
        }

        try
        {
            await action(connection);
        }
        finally
        {
            // a connection that was closed by an error has lost its lock
            if (connection.State == ConnectionState.Open)
            {
                await DistributedLockHelper.ReleaseSessionLock(connection, lockName);
            }
        }
    }

    private static async Task<IReadOnlyList<string>> GetTableNamesAsync(SqlConnection connection, Guid? streamId)
    {
        var getTablesSql = """
            SELECT TABLE_NAME
            FROM INFORMATION_SCHEMA.TABLES
            WHERE TABLE_TYPE = 'BASE TABLE'
            AND TABLE_SCHEMA = 'dbo'
            """;
        if (streamId.HasValue)
        {
            // [_] because _ matches any character
            getTablesSql += $"\nAND TABLE_NAME LIKE 'Stream[_]{streamId.Value}%'";
        }

        var list = new List<string>();
        await using var command = new SqlCommand(getTablesSql, connection)
        {
            CommandType = CommandType.Text
        };
        await using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            list.Add(reader.GetString(0));
        }

        return list;
    }

    private async Task DropOrTruncateCacheTablesAsync(SqlConnection connection, Guid streamId, IEnumerable<string> tableNames)
    {
        foreach (var tableName in tableNames)
        {
            // an error that closed the connection fails every other table too, they are removed by the next daily clean up
            if (connection.State != ConnectionState.Open)
            {
                _logger.LogWarning("The connection to the stream cache database was closed. Skipping the other tables of Stream '{StreamId}'.", streamId);
                return;
            }

            await DropOrTruncateCacheTableAsync(connection, streamId, tableName);
        }
    }

    private async Task DropOrTruncateCacheTableAsync(SqlConnection connection, Guid streamId, string tableName)
    {
        _logger.LogInformation("Dropping table {TableName} for Stream '{StreamId}'.", tableName, streamId);
        try
        {
            await ExecuteOnCacheTableAsync(connection, streamId, tableName, "DROP TABLE");
            _logger.LogInformation("Dropped table {TableName} for Stream '{StreamId}'.", tableName, streamId);
            return;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to drop table {TableName} for Stream '{StreamId}'. Truncating it instead.", tableName, streamId);
        }

        if (connection.State != ConnectionState.Open)
        {
            return;
        }

        try
        {
            await ExecuteOnCacheTableAsync(connection, streamId, tableName, "TRUNCATE TABLE");
            _logger.LogWarning("Table {TableName} for Stream '{StreamId}' was truncated because it could not be dropped. Please remove it, and its history table, manually.", tableName, streamId);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to truncate table {TableName} for Stream '{StreamId}'. Please remove it, and its history table, manually.", tableName, streamId);
        }
    }

    /// <summary>
    /// Runs the statement on the table and its history table, both or none. Neither can be dropped or truncated while the table is
    /// system-versioned, so that is turned off.
    /// </summary>
    private static async Task ExecuteOnCacheTableAsync(SqlConnection connection, Guid streamId, string tableName, string statement)
    {
        var prefix = CacheTableHelper.GetCacheTableName(streamId);
        var suffix = tableName[prefix.Length..];
        var table = QuoteTableName($"{prefix}{suffix}");
        var historyTable = QuoteTableName($"{prefix}_History{suffix}");

        // a quote is doubled in a string literal only, not in an identifier
        var sql =
            $"""
             IF OBJECTPROPERTY(OBJECT_ID(N'{table.Replace("'", "''")}'), 'TableTemporalType') = 2
             ALTER TABLE {table} SET ( SYSTEM_VERSIONING = OFF  );
             IF  EXISTS (SELECT * FROM sys.objects WHERE object_id = OBJECT_ID(N'{table.Replace("'", "''")}') AND type in (N'U'))
             {statement} {table};
             IF  EXISTS (SELECT * FROM sys.objects WHERE object_id = OBJECT_ID(N'{historyTable.Replace("'", "''")}') AND type in (N'U'))
             {statement} {historyTable};
             """;

        // DDL is not allowed in a snapshot transaction, which a pooled connection may have been left in
        await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);
        await using var command = new SqlCommand(sql, connection, transaction)
        {
            CommandType = CommandType.Text
        };
        _ = await command.ExecuteNonQueryAsync();
        await transaction.CommitAsync();
    }

    private static string QuoteTableName(string tableName)
    {
        return $"[dbo].[{tableName.Replace("]", "]]")}]";
    }
}
