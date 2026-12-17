using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;

using Castle.Windsor;

using CluedIn.Connector.FileStorage.Common.Connector;
using CluedIn.Core;

using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;

using Moq;

using Xunit;

namespace CluedIn.Connector.FileStorage.Common.Tests.Integration;

/// <summary>
/// Removes real tables of a stream. Only the tables of the test's own stream are cleaned up, the database is shared with other tests.
/// Needs INTEGRATIONTEST_STREAMCACHE (a base64 encoded SQL Server connection string).
/// </summary>
public class StreamCacheCleanupTests
{
    private readonly Guid _streamId = Guid.NewGuid();
    private readonly Mock<ILogger> _logger = new();
    private readonly string _connectionString = StreamCacheTestConnection.ConnectionString;

    private string Table => CacheTableHelper.GetCacheTableName(_streamId);

    private StreamCacheTableRemover Remover => new(_logger.Object, _connectionString);

    [Fact]
    public async Task CleanUpStream_RemovesTheArchivedTablesExceptTheMostRecent()
    {
        try
        {
            await CreateTablesAsync();
            var streamTables = StreamCacheTables.FromTableNames(await Remover.GetTableNamesAsync()).Single(tables => tables.StreamId == _streamId);
            var cleaner = new StreamCacheCleaner(_logger.Object, new ApplicationContext(new WindsorContainer()));

            await cleaner.CleanUpStreamAsync(Remover, streamTables, streamExists: true);

            var expectedTables = new[]
            {
                Table,
                $"{Table}_20250103000000",
                $"{Table}_ExportHistory_ExportHistory",
                $"{Table}_History",
                $"{Table}_History_20250103000000",
            };
            Assert.Equal(expectedTables.OrderBy(name => name, StringComparer.Ordinal), await GetStreamTablesAsync());
            Assert.Equal(1, await CountRowsAsync(Table));
            Assert.Equal(1, await CountRowsAsync($"{Table}_History"));
            Assert.Equal(1, await CountRowsAsync($"{Table}_20250103000000"));
            Assert.Equal(1, await CountRowsAsync($"{Table}_History_20250103000000"));
            Assert.Empty(GetLogged(LogLevel.Error));
            Assert.NotEmpty(GetLogged(LogLevel.Information));
            Assert.Empty(GetLogged(LogLevel.Warning));
        }
        finally
        {
            await Remover.RemoveAllTablesAsync(_streamId);
        }
    }

    [Fact]
    public async Task CleanUpStream_WhenTheStreamDoesNotExist_RemovesAllItsTables()
    {
        try
        {
            await CreateTablesAsync();
            var streamTables = StreamCacheTables.FromTableNames(await Remover.GetTableNamesAsync()).Single(tables => tables.StreamId == _streamId);
            var cleaner = new StreamCacheCleaner(_logger.Object, new ApplicationContext(new WindsorContainer()));

            await cleaner.CleanUpStreamAsync(Remover, streamTables, streamExists: false);

            Assert.Empty(await GetStreamTablesAsync());
            Assert.Empty(GetLogged(LogLevel.Error));
            Assert.Empty(GetLogged(LogLevel.Warning));
        }
        finally
        {
            await Remover.RemoveAllTablesAsync(_streamId);
        }
    }

    [Fact]
    public async Task CleanUpStream_WhenTheRemovalOfTheStreamHoldsTheLock_SkipsTheStream()
    {
        var lockName = $"RemoveTable_{_streamId}";
        await using var lockConnection = new SqlConnection(_connectionString);
        try
        {
            await CreateTablesAsync();
            await lockConnection.OpenAsync();
            Assert.True(await DistributedLockHelper.TryAcquireExclusiveSessionLock(lockConnection, lockName, 100));
            var streamTables = StreamCacheTables.FromTableNames(await Remover.GetTableNamesAsync()).Single(tables => tables.StreamId == _streamId);
            var cleaner = new StreamCacheCleaner(_logger.Object, new ApplicationContext(new WindsorContainer()));

            await cleaner.CleanUpStreamAsync(Remover, streamTables, streamExists: false);

            Assert.Equal(9, (await GetStreamTablesAsync()).Count);
        }
        finally
        {
            // closing the connection releases the lock
            await lockConnection.CloseAsync();
            await Remover.RemoveAllTablesAsync(_streamId);
        }
    }

    [Fact]
    public async Task CleanUpStream_WhenATableCannotBeDropped_TruncatesIt()
    {
        var blockedTable = $"{Table}_20250102000000";
        var blockedHistoryTable = $"{Table}_History_20250102000000";
        var trigger = $"PreventDrop_{_streamId}";
        try
        {
            await CreateTablesAsync();

            // only prevents the drop of that table, the database is shared with other tests
            await ExecuteAsync($"""
                CREATE TRIGGER [{trigger}] ON DATABASE FOR DROP_TABLE AS
                IF EVENTDATA().value('(/EVENT_INSTANCE/ObjectName)[1]', 'nvarchar(256)') = N'{blockedTable}'
                BEGIN
                    RAISERROR('Simulated failure to drop the table.', 16, 1);
                    ROLLBACK;
                END
                """);
            var streamTables = StreamCacheTables.FromTableNames(await Remover.GetTableNamesAsync()).Single(tables => tables.StreamId == _streamId);
            var cleaner = new StreamCacheCleaner(_logger.Object, new ApplicationContext(new WindsorContainer()));

            await cleaner.CleanUpStreamAsync(Remover, streamTables, streamExists: true);

            var tables = await GetStreamTablesAsync();
            Assert.Contains(blockedTable, tables);
            Assert.Contains(blockedHistoryTable, tables);
            Assert.DoesNotContain($"{Table}_20250101000000", tables);
            Assert.Equal(0, await CountRowsAsync(blockedTable));
            Assert.Equal(0, await CountRowsAsync(blockedHistoryTable));
            Assert.Equal(1, await CountRowsAsync(Table));
            Assert.Equal(1, await CountRowsAsync($"{Table}_History"));
            Assert.Equal(1, await CountRowsAsync($"{Table}_20250103000000"));
            Assert.Equal(1, await CountRowsAsync($"{Table}_History_20250103000000"));
            Assert.Single(GetLogged(LogLevel.Error));

            var warning = Assert.Single(GetLogged(LogLevel.Warning));
            Assert.Contains(blockedTable, warning);
            Assert.Contains("manually", warning);

            // the truncated table is removed by a later run
            await ExecuteAsync($"DROP TRIGGER [{trigger}] ON DATABASE");
            await cleaner.CleanUpStreamAsync(Remover, streamTables, streamExists: true);
            Assert.DoesNotContain(blockedTable, await GetStreamTablesAsync());
            Assert.DoesNotContain(blockedHistoryTable, await GetStreamTablesAsync());
        }
        finally
        {
            await ExecuteAsync($"DROP TRIGGER IF EXISTS [{trigger}] ON DATABASE");
            await Remover.RemoveAllTablesAsync(_streamId);
        }
    }

    [Fact]
    public async Task RemoveAllTables_RemovesEveryTableOfTheStream()
    {
        try
        {
            await CreateTablesAsync();

            await Remover.RemoveAllTablesAsync(_streamId);

            Assert.Empty(await GetStreamTablesAsync());
            Assert.Empty(GetLogged(LogLevel.Error));
        }
        finally
        {
            await Remover.RemoveAllTablesAsync(_streamId);
        }
    }

    [Fact]
    public async Task CleanUpStream_IgnoresTheTablesOfOtherSchemas()
    {
        var schema = $"xunit_{_streamId:N}";
        try
        {
            await CreateTablesAsync();
            await ExecuteAsync($"EXEC('CREATE SCHEMA [{schema}]')");
            // a table with the name of the most recent archive, it would make that archive look obsolete
            await ExecuteAsync($"CREATE TABLE [{schema}].[{Table}_20250103000000] ([Id] INT)");
            var streamTables = StreamCacheTables.FromTableNames(await Remover.GetTableNamesAsync()).Single(tables => tables.StreamId == _streamId);
            var cleaner = new StreamCacheCleaner(_logger.Object, new ApplicationContext(new WindsorContainer()));

            await cleaner.CleanUpStreamAsync(Remover, streamTables, streamExists: true);

            Assert.Equal(1, await CountRowsAsync($"{Table}_20250103000000"));
            Assert.DoesNotContain($"{Table}_20250102000000", await GetStreamTablesAsync());
        }
        finally
        {
            await ExecuteAsync($"DROP TABLE IF EXISTS [{schema}].[{Table}_20250103000000]");
            await ExecuteAsync($"DROP SCHEMA IF EXISTS [{schema}]");
            await Remover.RemoveAllTablesAsync(_streamId);
        }
    }

    [Fact]
    public async Task CleanUpTables_WhenNoStreamsAreFound_KeepsTheTablesOfTheStreamsThatDoNotExist()
    {
        try
        {
            await CreateTablesAsync();
            var cleaner = new StreamCacheCleaner(_logger.Object, new ApplicationContext(new WindsorContainer()));

            await cleaner.CleanUpTablesAsync(Remover, await GetOwnTableNamesAsync(), () => Task.FromResult(new HashSet<Guid>()), _ => Task.FromResult(true), () => Task.FromResult(true));

            Assert.Equal(9, (await GetStreamTablesAsync()).Count);
            Assert.Contains(GetLogged(LogLevel.Warning), warning => warning.Contains("No streams were found"));
        }
        finally
        {
            await Remover.RemoveAllTablesAsync(_streamId);
        }
    }

    [Fact]
    public async Task CleanUpTables_WhenOnlyHistoryTablesAreLeft_RemovesThem()
    {
        try
        {
            await ExecuteAsync($"CREATE TABLE [{Table}_History_20250101000000] ([Id] INT)");
            await ExecuteAsync($"CREATE TABLE [{StorageExportEntitiesJobBase.GetExportHistoryTableName(_streamId)}] ([Id] INT)");
            var cleaner = new StreamCacheCleaner(_logger.Object, new ApplicationContext(new WindsorContainer()));

            await cleaner.CleanUpTablesAsync(Remover, await GetOwnTableNamesAsync(), () => Task.FromResult(new HashSet<Guid> { Guid.NewGuid() }), _ => Task.FromResult(true), () => Task.FromResult(true));

            Assert.Empty(await GetStreamTablesAsync());
            Assert.Empty(GetLogged(LogLevel.Error));
        }
        finally
        {
            await Remover.RemoveAllTablesAsync(_streamId);
        }
    }

    [Fact]
    public async Task CleanUpTables_WhenTheLockIsLost_SkipsTheStreams()
    {
        try
        {
            await CreateTablesAsync();
            var cleaner = new StreamCacheCleaner(_logger.Object, new ApplicationContext(new WindsorContainer()));

            await cleaner.CleanUpTablesAsync(Remover, await GetOwnTableNamesAsync(), () => Task.FromResult(new HashSet<Guid> { Guid.NewGuid() }), _ => Task.FromResult(true), () => Task.FromResult(false));

            Assert.Equal(9, (await GetStreamTablesAsync()).Count);
        }
        finally
        {
            await Remover.RemoveAllTablesAsync(_streamId);
        }
    }

    [Fact]
    public async Task CleanUpTables_WhenTheRemovalOfTheStreamIsNotConfirmed_KeepsItsTables()
    {
        try
        {
            await CreateTablesAsync();
            var cleaner = new StreamCacheCleaner(_logger.Object, new ApplicationContext(new WindsorContainer()));
            var checkedStreamIds = new List<Guid>();

            await cleaner.CleanUpTablesAsync(
                Remover,
                await GetOwnTableNamesAsync(),
                () => Task.FromResult(new HashSet<Guid> { Guid.NewGuid() }),
                streamTables =>
                {
                    checkedStreamIds.Add(streamTables.StreamId);
                    return Task.FromResult(false);
                },
                () => Task.FromResult(true));

            Assert.Equal(new[] { _streamId }, checkedStreamIds);
            Assert.Equal(9, (await GetStreamTablesAsync()).Count);
            Assert.Empty(GetLogged(LogLevel.Error));
        }
        finally
        {
            await Remover.RemoveAllTablesAsync(_streamId);
        }
    }

    [Fact]
    public async Task CleanUpTables_WhenTheStreamExists_DoesNotCheckItsRemoval()
    {
        try
        {
            await CreateTablesAsync();
            var cleaner = new StreamCacheCleaner(_logger.Object, new ApplicationContext(new WindsorContainer()));

            await cleaner.CleanUpTablesAsync(
                Remover,
                await GetOwnTableNamesAsync(),
                () => Task.FromResult(new HashSet<Guid> { _streamId }),
                _ => throw new InvalidOperationException("The removal of a stream that exists is checked."),
                () => Task.FromResult(true));

            // the two older archives and their history tables are removed
            Assert.Equal(5, (await GetStreamTablesAsync()).Count);
            Assert.Empty(GetLogged(LogLevel.Error));
        }
        finally
        {
            await Remover.RemoveAllTablesAsync(_streamId);
        }
    }

    [Fact]
    public async Task GetProviderDefinitionId_ReadsTheCurrentTableFirst()
    {
        var current = Guid.NewGuid();
        try
        {
            await CreateTableWithProviderDefinitionIdAsync(Table, current);
            await CreateTableWithProviderDefinitionIdAsync($"{Table}_20250101000000", Guid.NewGuid());

            var streamTables = StreamCacheTables.FromTableNames(await GetOwnTableNamesAsync()).Single();

            Assert.Equal(current, await Remover.GetProviderDefinitionIdAsync(streamTables));
        }
        finally
        {
            await Remover.RemoveAllTablesAsync(_streamId);
        }
    }

    [Fact]
    public async Task GetProviderDefinitionId_WhenTheCurrentTableIsEmpty_ReadsTheNewestArchive()
    {
        var newest = Guid.NewGuid();
        try
        {
            await CreateTableWithProviderDefinitionIdAsync(Table, null);
            await CreateTableWithProviderDefinitionIdAsync($"{Table}_20250101000000", Guid.NewGuid());
            await CreateTableWithProviderDefinitionIdAsync($"{Table}_20250102000000", newest);

            var streamTables = StreamCacheTables.FromTableNames(await GetOwnTableNamesAsync()).Single();

            Assert.Equal(newest, await Remover.GetProviderDefinitionIdAsync(streamTables));
        }
        finally
        {
            await Remover.RemoveAllTablesAsync(_streamId);
        }
    }

    [Fact]
    public async Task GetProviderDefinitionId_WhenOnlyAHistoryTableHasRows_ReadsIt()
    {
        var historic = Guid.NewGuid();
        try
        {
            await CreateTableWithProviderDefinitionIdAsync($"{Table}_History_20250101000000", historic);
            await ExecuteAsync($"CREATE TABLE [{StorageExportEntitiesJobBase.GetExportHistoryTableName(_streamId)}] ([Id] INT)");

            var streamTables = StreamCacheTables.FromTableNames(await GetOwnTableNamesAsync()).Single();

            Assert.Equal(historic, await Remover.GetProviderDefinitionIdAsync(streamTables));
        }
        finally
        {
            await Remover.RemoveAllTablesAsync(_streamId);
        }
    }

    [Fact]
    public async Task GetProviderDefinitionId_WhenNoTableHasOne_IsNull()
    {
        try
        {
            await CreateTablesAsync();

            var streamTables = StreamCacheTables.FromTableNames(await GetOwnTableNamesAsync()).Single();

            Assert.Null(await Remover.GetProviderDefinitionIdAsync(streamTables));
        }
        finally
        {
            await Remover.RemoveAllTablesAsync(_streamId);
        }
    }

    [Fact]
    public async Task RemoveAllTables_WithQuotesAndBracketsInTheName_RemovesTheTable()
    {
        try
        {
            var tableName = $"{Table}_o'x]y";
            await ExecuteAsync($"CREATE TABLE [{tableName.Replace("]", "]]")}] ([Id] INT)");

            await Remover.RemoveAllTablesAsync(_streamId);

            Assert.Empty(await GetStreamTablesAsync());
            Assert.Empty(GetLogged(LogLevel.Error));
        }
        finally
        {
            await Remover.RemoveAllTablesAsync(_streamId);
        }
    }

    /// <summary>
    /// The tables of the test's stream only: the clean up of the tables of other tests would remove them.
    /// </summary>
    private async Task<IReadOnlyList<string>> GetOwnTableNamesAsync()
    {
        return (await Remover.GetTableNamesAsync()).Where(name => name.StartsWith(Table, StringComparison.Ordinal)).ToList();
    }

    private List<string> GetLogged(LogLevel level)
    {
        return _logger.Invocations
            .Where(invocation => invocation.Method.Name == nameof(ILogger.Log) && level.Equals(invocation.Arguments[0]))
            .Select(invocation => invocation.Arguments[2].ToString())
            .ToList();
    }

    private async Task<List<string>> GetStreamTablesAsync()
    {
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand($"SELECT name FROM sys.tables WHERE name LIKE '{Table}%'", connection);
        await using var reader = await command.ExecuteReaderAsync();
        var names = new List<string>();
        while (await reader.ReadAsync())
        {
            names.Add(reader.GetString(0));
        }

        return names.OrderBy(name => name, StringComparer.Ordinal).ToList();
    }

    private async Task<int> CountRowsAsync(string tableName)
    {
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand($"SELECT COUNT(*) FROM [{tableName}]", connection);
        return (int)await command.ExecuteScalarAsync();
    }

    /// <summary>
    /// A table with the column that the connector writes the export target to, and a row with that value unless it is null.
    /// </summary>
    private async Task CreateTableWithProviderDefinitionIdAsync(string tableName, Guid? providerDefinitionId)
    {
        await ExecuteAsync($"CREATE TABLE [{tableName}] ([Id] UNIQUEIDENTIFIER NOT NULL PRIMARY KEY, [ProviderDefinitionId] UNIQUEIDENTIFIER NULL)");
        if (providerDefinitionId.HasValue)
        {
            await ExecuteAsync($"INSERT [{tableName}] ([Id], [ProviderDefinitionId]) VALUES (NEWID(), '{providerDefinitionId}')");
        }
    }

    private async Task CreateTablesAsync()
    {
        foreach (var suffix in new[] { string.Empty, "_20250101000000", "_20250102000000", "_20250103000000" })
        {
            await ExecuteAsync($"""
                CREATE TABLE [{Table}{suffix}] (
                    [Id] UNIQUEIDENTIFIER NOT NULL PRIMARY KEY,
                    [Value] INT NOT NULL,
                    [ValidFrom] DATETIME2 GENERATED ALWAYS AS ROW START HIDDEN,
                    [ValidTo] DATETIME2 GENERATED ALWAYS AS ROW END HIDDEN,
                    PERIOD FOR SYSTEM_TIME(ValidFrom, ValidTo)
                ) WITH (SYSTEM_VERSIONING = ON (HISTORY_TABLE = dbo.[{Table}_History{suffix}]));
                """);

            // the update adds a row to the history table
            await ExecuteAsync($"INSERT [{Table}{suffix}] ([Id], [Value]) VALUES (NEWID(), 0)");
            await ExecuteAsync($"UPDATE [{Table}{suffix}] SET [Value] = 1");
        }

        await ExecuteAsync($"CREATE TABLE [{StorageExportEntitiesJobBase.GetExportHistoryTableName(_streamId)}] ([Id] INT)");
    }

    private async Task ExecuteAsync(string sql)
    {
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }
}
