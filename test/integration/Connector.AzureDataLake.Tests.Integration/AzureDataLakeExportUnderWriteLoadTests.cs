using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net.Http;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

using CluedIn.Connector.FileStorage.Common;
using CluedIn.Connector.FileStorage.Common.Connector;
using CluedIn.Core.Connectors;
using CluedIn.Core.Data;
using CluedIn.Core.Data.Parts;
using CluedIn.Core.Data.Vocabularies;
using CluedIn.Core.Processing;
using CluedIn.Core.Streams.Models;

using Microsoft.Data.SqlClient;

using Moq;

using Xunit;

namespace CluedIn.Connector.AzureDataLake.Tests.Integration;

/// <summary>
/// Runs the real <see cref="AzureDataLakeExportEntitiesJob"/> on a large stream cache table while writers keep calling the
/// real <c>StoreData</c> of the connector, and while other threads keep the data IO of the database busy. Shows that the
/// export writes its file and that the writers can still write.
/// Only runs when EXPORTLOAD_ROWS is set (it needs a large database and minutes). Also needs INTEGRATIONTEST_STREAMCACHE
/// and ADL2_ACCOUNTNAME / ADL2_ACCOUNTKEY.
/// EXPORTLOAD_WRITERS (80), EXPORTLOAD_IO_THREADS (8, scanning dbo.T without locks when it exists),
/// EXPORTLOAD_PADDING (characters of padding in every row, 2000),
/// EXPORTLOAD_REUSE_TABLE (the cache table of an earlier run, renamed to this stream's table instead of filling a new one),
/// EXPORTLOAD_EXPORT_FIRST (1: the export starts on the quiet database and the load starts once its full read runs),
/// EXPORTLOAD_IO_THREADS_FILE (a file with the number of io threads to run, read every 5 seconds, up to EXPORTLOAD_IO_THREADS),
/// EXPORTLOAD_WRITERS_FILE (a file with the number of writers to run, read every 5 seconds, up to EXPORTLOAD_WRITERS),
/// EXPORTLOAD_WRITER_DELAY_FILE (a file with the milliseconds every writer waits between two StoreData calls, read every 5 seconds).
/// </summary>
public partial class AzureDataLakeConnectorTests
{
    [Fact]
    public async Task Export_WhileStoreDataWritesAndDataIoIsBusy_WritesTheFileAndTheWritersCanWrite()
    {
        if (!int.TryParse(Environment.GetEnvironmentVariable("EXPORTLOAD_ROWS"), out var rowCount))
        {
            return;
        }

        // SqlClient needs an extension package for Authentication=Active Directory Managed Identity, so the token of the managed
        // identity of the machine (an Azure VM) is got here
        SqlAuthenticationProvider.SetProvider(SqlAuthenticationMethod.ActiveDirectoryManagedIdentity, new ManagedIdentityTokenProvider());

        var writerCount = GetSetting("EXPORTLOAD_WRITERS", 80);
        var ioThreadCount = GetSetting("EXPORTLOAD_IO_THREADS", 8);
        var padding = new string('p', GetSetting("EXPORTLOAD_PADDING", 2000));

        var configuration = CreateConfigurationWithStreamCache("csv");
        var connectionString = (string)configuration[nameof(StorageConfigurationConstants.StreamCacheConnectionString)];
        var jobData = CreateStorageConfiguration(configuration);
        var setupResult = await SetupContainer(
            jobData,
            StreamMode.Sync,
            timeProvider => timeProvider.Setup(x => x.GetUtcNow()).Returns(() => DateTimeOffset.UtcNow));
        var connector = setupResult.ConnectorMock.Object;
        var streamId = setupResult.StreamModel.Id;
        var tableName = CacheTableHelper.GetCacheTableName(streamId);
        Log($"stream {streamId}, table {tableName}, rows {rowCount}, writers {writerCount}, io threads {ioThreadCount}, padding {padding.Length}");

        var reuseTable = Environment.GetEnvironmentVariable("EXPORTLOAD_REUSE_TABLE");
        var exportFirst = Environment.GetEnvironmentVariable("EXPORTLOAD_EXPORT_FIRST") == "1";
        var fillWatch = Stopwatch.StartNew();
        if (string.IsNullOrEmpty(reuseTable))
        {
            // the first entity creates the table through the connector, the rest are copies of it with other ids
            var template = CreateLoadEntity(Guid.NewGuid(), 1, VersionChangeType.Added, padding);
            var templateResult = await connector.StoreData(setupResult.Context, setupResult.StreamModel, template);
            Assert.True(templateResult.State == SaveResultState.Success, string.Join(Environment.NewLine, templateResult.Exceptions.Select(x => x.ToString())));
            await FillAsync(connectionString, tableName, template.EntityId, rowCount - 1);
        }
        else
        {
            await RenameTableAsync(connectionString, reuseTable, tableName);
        }

        var ids = await LoadIdsAsync(connectionString, tableName);
        Log($"table {(string.IsNullOrEmpty(reuseTable) ? "filled" : $"{reuseTable} reused")} with {ids.Count} rows in {fillWatch.Elapsed.TotalSeconds:F0} s, export first: {exportFirst}");
        if (string.IsNullOrEmpty(reuseTable))
        {
            Assert.Equal(rowCount, ids.Count);
        }

        rowCount = ids.Count;

        using var stop = new CancellationTokenSource();
        var samples = new ConcurrentQueue<StoreSample>();

        // above the persist versions of an earlier run on a reused table
        var persistVersion = (long)(DateTime.UtcNow - new DateTime(2026, 1, 1)).TotalSeconds * 10;
        var writers = new List<Task>();
        var ioThreads = new List<Task>();
        var ioRows = 0L;
        var activeIoThreads = ioThreadCount;
        var activeWriters = writerCount;
        var writerDelayMilliseconds = 0;
        var progress = Task.CompletedTask;
        async Task StartLoadAsync()
        {
        writers = Enumerable.Range(0, writerCount)
            .Select(index => Task.Run(async () =>
            {
                var random = new Random(index);
                while (!stop.IsCancellationRequested)
                {
                    if (index >= activeWriters)
                    {
                        await Task.Delay(1000, CancellationToken.None);
                        continue;
                    }

                    if (writerDelayMilliseconds > 0)
                    {
                        await Task.Delay(writerDelayMilliseconds, CancellationToken.None);
                    }

                    var entity = CreateLoadEntity(
                        ids[random.Next(ids.Count)],
                        (int)Interlocked.Increment(ref persistVersion),
                        VersionChangeType.Changed,
                        padding);
                    var start = Stopwatch.GetTimestamp();
                    string error = null;
                    try
                    {
                        var result = await connector.StoreData(setupResult.Context, setupResult.StreamModel, entity);
                        if (result.State != SaveResultState.Success)
                        {
                            error = result.State.ToString();
                        }
                    }
                    catch (Exception ex)
                    {
                        error = ex.GetType().Name;
                    }

                    samples.Enqueue(new StoreSample(start, Stopwatch.GetTimestamp(), error));
                }
            }))
            .ToList();

        ioThreads = await TableExistsAsync(connectionString, "dbo.T")
            ? Enumerable.Range(0, ioThreadCount).Select(index => Task.Run(() => ScanUntilStoppedAsync(connectionString, index, stop.Token, () => index < activeIoThreads, () => Interlocked.Increment(ref ioRows)))).ToList()
            : [];
        var ioThreadsFile = Environment.GetEnvironmentVariable("EXPORTLOAD_IO_THREADS_FILE");
        var writersFile = Environment.GetEnvironmentVariable("EXPORTLOAD_WRITERS_FILE");
        var writerDelayFile = Environment.GetEnvironmentVariable("EXPORTLOAD_WRITER_DELAY_FILE");
        if (!string.IsNullOrEmpty(ioThreadsFile) || !string.IsNullOrEmpty(writersFile) || !string.IsNullOrEmpty(writerDelayFile))
        {
            ioThreads.Add(Task.Run(async () =>
            {
                while (!stop.IsCancellationRequested)
                {
                    var wantedIoThreads = await ReadCountAsync(ioThreadsFile);
                    if (wantedIoThreads.HasValue && wantedIoThreads != activeIoThreads)
                    {
                        activeIoThreads = Math.Clamp(wantedIoThreads.Value, 0, ioThreadCount);
                        Log($"  io threads now {activeIoThreads}");
                    }

                    var wantedWriters = await ReadCountAsync(writersFile);
                    if (wantedWriters.HasValue && wantedWriters != activeWriters)
                    {
                        activeWriters = Math.Clamp(wantedWriters.Value, 0, writerCount);
                        Log($"  writers now {activeWriters}");
                    }

                    var wantedDelay = await ReadCountAsync(writerDelayFile);
                    if (wantedDelay.HasValue && wantedDelay != writerDelayMilliseconds)
                    {
                        writerDelayMilliseconds = Math.Max(0, wantedDelay.Value);
                        Log($"  delay between StoreData calls now {writerDelayMilliseconds} ms");
                    }

                    await Task.Delay(TimeSpan.FromSeconds(5), CancellationToken.None);
                }
            }));
        }

        progress = Task.Run(async () =>
        {
            var from = Stopwatch.GetTimestamp();
            var lastIo = 0L;
            while (!stop.IsCancellationRequested)
            {
                await Task.Delay(TimeSpan.FromSeconds(30), CancellationToken.None);
                var to = Stopwatch.GetTimestamp();
                var io = Interlocked.Read(ref ioRows);
                Log($"  writers {activeWriters} (delay {writerDelayMilliseconds} ms), {Stats(samples.Where(x => x.Start >= from && x.Start < to).ToList(), Seconds(from, to))} | io threads {activeIoThreads}, {(io - lastIo) / Seconds(from, to):F0} rows/s | {await ResourceStatsAsync(connectionString, 30)}");
                from = to;
                lastIo = io;
            }
        });

        }

        var exportJob = CreateExportJob(setupResult);
        Task<StorageExportEntitiesJobBase.ExportResult> RunExportAsync() => exportJob.DoRunInternalAsync(setupResult.Context, new StorageJobArgs
        {
            Schedule = "* * * * *",
            Message = streamId.ToString(),
            IsTriggeredFromJobServer = true,
        });

        long exportStart;
        Task<StorageExportEntitiesJobBase.ExportResult> export;
        if (exportFirst)
        {
            // the export starts on the quiet database, and the load starts once its full read of the table runs
            exportStart = Stopwatch.GetTimestamp();
            Log("export started");
            export = RunExportAsync();
            while (!export.IsCompleted && !await IsFullReadRunningAsync(connectionString, tableName))
            {
                await Task.Delay(500);
            }

            Log(export.IsCompleted ? "the export ended before its full read was seen" : $"full read running after {Seconds(exportStart, Stopwatch.GetTimestamp()):F1} s, load started");
            await StartLoadAsync();
        }
        else
        {
            // the writers and the io threads run on their own first, then the export runs while they keep going
            await StartLoadAsync();
            await Task.Delay(TimeSpan.FromSeconds(60));
            exportStart = Stopwatch.GetTimestamp();
            Log("export started");
            export = RunExportAsync();
        }

        var exportResult = await export;
        var exportEnd = Stopwatch.GetTimestamp();
        Log($"export ended after {Seconds(exportStart, exportEnd):F0} s: exported={exportResult.HasExported} reason={exportResult.Reason} file={exportResult.FilePath?.ToString()}");

        // the writers keep going a little after the export
        await Task.Delay(TimeSpan.FromSeconds(30));
        stop.Cancel();
        await Task.WhenAll(writers);
        await Task.WhenAll(ioThreads);
        await progress;

        var all = samples.ToList();
        var before = all.Where(x => x.Start < exportStart).ToList();
        var during = all.Where(x => x.Start >= exportStart && x.Start <= exportEnd).ToList();
        if (before.Count > 0)
        {
            Log($"writers before the export: {Stats(before, Seconds(before.Min(x => x.Start), exportStart))}");
        }

        Log($"writers during the export: {Stats(during, Seconds(exportStart, exportEnd))}");

        var path = await WaitForFileToBeCreated(setupResult, TimeSpan.FromMinutes(5));
        var lines = 0L;
        await using (var contents = await GetFileClient(setupResult, path).OpenReadAsync())
        using (var reader = new StreamReader(contents))
        {
            while (await reader.ReadLineAsync() != null)
            {
                lines++;
            }
        }

        Log($"file {path.DirectoryPath}/{path.Name} in file system {((AzureDataLakeConnectorConfiguration)setupResult.StorageConfiguration).FileSystemName} of {path.ContentLength} bytes with {lines - 1} rows");

        Assert.True(exportResult.HasExported, exportResult.Reason);
        Assert.Equal(rowCount, lines - 1);
        Assert.NotEmpty(during);
        Assert.DoesNotContain(during, sample => sample.Error != null);
    }

    private sealed record StoreSample(long Start, long End, string Error);

    private sealed class ManagedIdentityTokenProvider : SqlAuthenticationProvider
    {
        private static readonly HttpClient _client = new();

        public override bool IsSupported(SqlAuthenticationMethod authenticationMethod) => authenticationMethod == SqlAuthenticationMethod.ActiveDirectoryManagedIdentity;

        public override async Task<SqlAuthenticationToken> AcquireTokenAsync(SqlAuthenticationParameters parameters)
        {
            var resource = parameters.Resource.TrimEnd('/') + "/";
            using var request = new HttpRequestMessage(HttpMethod.Get, $"http://169.254.169.254/metadata/identity/oauth2/token?api-version=2018-02-01&resource={Uri.EscapeDataString(resource)}");
            request.Headers.Add("Metadata", "true");
            using var response = await _client.SendAsync(request);
            response.EnsureSuccessStatusCode();
            using var json = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
            var expiresOn = DateTimeOffset.FromUnixTimeSeconds(long.Parse(json.RootElement.GetProperty("expires_on").GetString()));
            return new SqlAuthenticationToken(json.RootElement.GetProperty("access_token").GetString(), expiresOn);
        }
    }

    private void Log(string message)
    {
        var line = $"{DateTime.UtcNow:HH:mm:ss} {message}";
        Console.WriteLine(line);
        TestOutputHelper.WriteLine(line);
    }

    private static async Task<int?> ReadCountAsync(string path)
    {
        return !string.IsNullOrEmpty(path) && File.Exists(path) && int.TryParse((await File.ReadAllTextAsync(path, CancellationToken.None)).Trim(), out var count)
            ? count
            : null;
    }

    private static int GetSetting(string name, int defaultValue)
    {
        return int.TryParse(Environment.GetEnvironmentVariable(name), out var value) ? value : defaultValue;
    }

    private ConnectorEntityData CreateLoadEntity(Guid id, int persistVersion, VersionChangeType changeType, string padding)
    {
        var code = EntityCode.FromKey($"/Person#Load:{id}");
        return new ConnectorEntityData(
            changeType,
            StreamMode.Sync,
            id,
            new ConnectorEntityPersistInfo("hash", persistVersion),
            null,
            code,
            "/Person",
            [
                new ConnectorPropertyData("user.lastName", $"Last {persistVersion}",
                    new VocabularyKeyConnectorPropertyDataType(new VocabularyKey("user.lastName"))),
                new ConnectorPropertyData("user.padding", padding,
                    new VocabularyKeyConnectorPropertyDataType(new VocabularyKey("user.padding"))),
                new ConnectorPropertyData("Name", $"Name {persistVersion}",
                    new EntityPropertyConnectorPropertyDataType(typeof(string))),
            ],
            [code],
            [],
            []);
    }

    private static async Task FillAsync(string connectionString, string tableName, Guid templateId, int rows)
    {
        string columns;
        await using (var connection = new SqlConnection(connectionString))
        {
            await connection.OpenAsync();
            await using var command = new SqlCommand("""
                SELECT STRING_AGG(CAST(QUOTENAME(name) AS nvarchar(max)), N', ') WITHIN GROUP (ORDER BY column_id)
                FROM sys.columns WHERE object_id = OBJECT_ID(QUOTENAME(@table)) AND generated_always_type = 0 AND name <> N'Id'
                """, connection);
            command.Parameters.AddWithValue("@table", tableName);
            columns = (string)await command.ExecuteScalarAsync();
        }

        const int chunk = 5_000;
        var done = 0;
        await Parallel.ForEachAsync(
            Enumerable.Range(0, (rows + chunk - 1) / chunk),
            new ParallelOptions { MaxDegreeOfParallelism = 4 },
            async (index, _) =>
            {
                var count = Math.Min(chunk, rows - index * chunk);
                await using var connection = new SqlConnection(connectionString);
                await connection.OpenAsync();
                await using var command = new SqlCommand($"""
                    INSERT INTO [{tableName}] ([Id], {columns})
                    SELECT NEWID(), {columns} FROM [{tableName}] CROSS JOIN (SELECT TOP ({count}) 1 AS n FROM sys.all_objects a CROSS JOIN sys.all_objects b) AS numbers
                    WHERE [Id] = @template
                    """, connection) { CommandTimeout = 0 };
                command.Parameters.AddWithValue("@template", templateId);
                await command.ExecuteNonQueryAsync();
                var total = Interlocked.Add(ref done, count);
                if (total / chunk % 20 == 0)
                {
                    Console.WriteLine($"{DateTime.UtcNow:HH:mm:ss}   filled {total} rows");
                }
            });
    }

    private static async Task RenameTableAsync(string connectionString, string from, string to)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand("DECLARE @name nvarchar(300) = N'dbo.' + QUOTENAME(@from); EXEC sp_rename @name, @to;", connection);
        command.Parameters.AddWithValue("@from", from);
        command.Parameters.AddWithValue("@to", to);
        await command.ExecuteNonQueryAsync();
    }

    // the full read of the export: its AS OF statement of the table, without TOP
    private static async Task<bool> IsFullReadRunningAsync(string connectionString, string tableName)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand("""
            SELECT COUNT(*) FROM sys.dm_exec_requests AS r CROSS APPLY sys.dm_exec_sql_text(r.sql_handle) AS t
            WHERE r.session_id <> @@SPID AND t.text LIKE N'%FOR SYSTEM_TIME AS OF%' AND t.text NOT LIKE N'%TOP (1)%' AND t.text LIKE N'%' + @table + N'%'
            """, connection);
        command.Parameters.AddWithValue("@table", tableName);
        return (int)await command.ExecuteScalarAsync() > 0;
    }

    private static async Task<List<Guid>> LoadIdsAsync(string connectionString, string tableName)
    {
        var ids = new List<Guid>();
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand($"SELECT [Id] FROM [{tableName}]", connection) { CommandTimeout = 0 };
        await using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            ids.Add(reader.GetGuid(0));
        }

        return ids;
    }

    private static async Task<bool> TableExistsAsync(string connectionString, string tableName)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand("SELECT OBJECT_ID(@table)", connection);
        command.Parameters.AddWithValue("@table", tableName);
        return await command.ExecuteScalarAsync() is not DBNull;
    }

    // Scans dbo.T (a table larger than the memory of the database) from random places, without locks, to keep the data IO busy
    private static async Task ScanUntilStoppedAsync(string connectionString, int seed, CancellationToken stop, Func<bool> isActive, Action onRow)
    {
        var random = new Random(seed);
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync();
        var bytes = new byte[16];
        while (!stop.IsCancellationRequested)
        {
            if (!isActive())
            {
                await Task.Delay(1000, CancellationToken.None);
                continue;
            }

            try
            {
                random.NextBytes(bytes);
                await using var command = new SqlCommand("SELECT * FROM dbo.T WITH (NOLOCK) WHERE Id > @from ORDER BY Id OFFSET 0 ROWS FETCH NEXT 50000 ROWS ONLY", connection) { CommandTimeout = 0 };
                command.Parameters.AddWithValue("@from", new Guid(bytes));
                await using var reader = await command.ExecuteReaderAsync();
                var values = new object[reader.FieldCount];
                while (!stop.IsCancellationRequested && isActive() && await reader.ReadAsync())
                {
                    reader.GetValues(values);
                    onRow();
                }
            }
            catch (SqlException)
            {
            }
        }
    }

    private static async Task<string> ResourceStatsAsync(string connectionString, int seconds)
    {
        try
        {
            await using var connection = new SqlConnection(connectionString);
            await connection.OpenAsync();
            await using var command = new SqlCommand("""
                SELECT MAX(avg_data_io_percent), MAX(avg_log_write_percent), MAX(avg_cpu_percent)
                FROM sys.dm_db_resource_stats WHERE end_time >= DATEADD(SECOND, -@seconds, SYSUTCDATETIME())
                """, connection);
            command.Parameters.AddWithValue("@seconds", seconds);
            await using var reader = await command.ExecuteReaderAsync();
            await reader.ReadAsync();
            return $"data io {reader[0]}% log {reader[1]}% cpu {reader[2]}%";
        }
        catch (SqlException ex)
        {
            return $"resource stats not available ({ex.Number})";
        }
    }

    private static string Stats(List<StoreSample> samples, double seconds)
    {
        var ok = samples.Where(x => x.Error == null).Select(x => Seconds(x.Start, x.End) * 1000).Order().ToList();
        var errors = string.Join(",", samples.Where(x => x.Error != null).GroupBy(x => x.Error).Select(g => $"{g.Key}={g.Count()}"));
        double Pct(double p) => ok.Count == 0 ? 0 : ok[Math.Clamp((int)Math.Ceiling(p * ok.Count) - 1, 0, ok.Count - 1)];
        return $"{samples.Count / Math.Max(seconds, 0.001):F0} StoreData/s p50={Pct(0.5):F0}ms p99={Pct(0.99):F0}ms max={(ok.Count == 0 ? 0 : ok.Max()):F0}ms >5s={ok.Count(x => x > 5000)} errors[{errors}]";
    }

    private static double Seconds(long from, long to) => (to - from) * 1.0 / Stopwatch.Frequency;
}
