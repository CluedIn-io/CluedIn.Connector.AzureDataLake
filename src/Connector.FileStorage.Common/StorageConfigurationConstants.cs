using System;
using System.Collections.Generic;

using CluedIn.Core;
using CluedIn.Core.Providers;
// ReSharper disable ArgumentsStyleStringLiteral

namespace CluedIn.Connector.FileStorage.Common;

public abstract class StorageConfigurationConstants : ConfigurationConstantsBase, IStorageConfigurationConstants
{
    internal const string ProviderDefinitionIdKey = "__ProviderDefinitionId__";
    internal const string ChangeTypeKey = "__ChangeType__";
    internal const string PersistVersionKey = "PersistVersion";
    internal const string TimestampKey = "Timestamp";
    internal const string EpochKey = "Epoch";

    public const string ContainerName = nameof(ContainerName);
    public const string OutputFormat = nameof(OutputFormat);
    public const string IsStreamCacheEnabled = nameof(IsStreamCacheEnabled);
    public const string StreamCacheConnectionString = nameof(StreamCacheConnectionString);
    public const string Schedule = nameof(Schedule);
    public const string UseCurrentTimeForExport = nameof(UseCurrentTimeForExport);
    public const string FileNamePattern = nameof(FileNamePattern);
    public const string ShouldWriteGuidAsString = nameof(ShouldWriteGuidAsString);
    public const string ShouldEscapeVocabularyKeys = nameof(ShouldEscapeVocabularyKeys);
    public const string CustomCron = nameof(CustomCron);
    public const string IsDeltaMode = nameof(IsDeltaMode);
    public const string IsSoftDelete = nameof(IsSoftDelete);
    public const string IsOverwriteEnabled = nameof(IsOverwriteEnabled);
    public const string IsArrayColumnsEnabled = nameof(IsArrayColumnsEnabled);

    public const string IdKey = "Id";
    public const string StreamCacheConnectionStringKey = "StreamCache";
    public const string CustomCronScheduleName = "CustomCron";

    internal static class OutputFormats
    {
        private static readonly HashSet<string> _allSupportedFormats = new(StringComparer.OrdinalIgnoreCase)
        {
            Csv,
            Json,
            Parquet,
        };
        private static readonly HashSet<string> _reducedSupportedFormats = new(StringComparer.OrdinalIgnoreCase)
        {
            Csv,
            Parquet,
        };

        public const string Csv = "CSV";
        public const string Json = "JSON";
        public const string Parquet = "Parquet";

        public static ICollection<string> AllSupportedFormats => _allSupportedFormats;

        public static ICollection<string> ReducedSupportedFormats => _reducedSupportedFormats;

        public static bool IsValid(string format, bool isReducedSupportedFormat = false)
        {
            return isReducedSupportedFormat
                ? _reducedSupportedFormats.Contains(format)
                : _allSupportedFormats.Contains(format);
        }
    }

    protected StorageConfigurationConstants(
        Guid providerId,
        string providerName,
        string componentName,
        string icon,
        string domain,
        string about,
        AuthMethods authMethods,
        string guideDetails,
        IEnumerable<Control> properties = null,
        IntegrationType integrationType = IntegrationType.Connector,
        string guideInstructions = "Provide authentication instructions here, if applicable",
        string featureCategory = "Connectivity",
        string featureDescription = "Expenses and Invoices against customers")
        : base(providerId, providerName, componentName, icon, domain, about, authMethods, guideDetails, properties, integrationType, guideInstructions, featureCategory, featureDescription)
    {
    }

    /// <summary>
    /// Environment key name for cache sync interval
    /// </summary>
    public string CacheSyncIntervalKeyName => $"Streams.{CacheKeyword}.CacheSyncInterval";

    /// <summary>
    /// Default value for Cache sync interval in milliseconds
    /// </summary>
    public int CacheSyncIntervalDefaultValue => 60_000;

    /// <summary>
    /// Environment key name for cache records threshold
    /// </summary>
    public string CacheRecordsThresholdKeyName => $"Streams.{CacheKeyword}.CacheRecordsThreshold";

    /// <summary>
    /// Default value for Cache records threshold
    /// </summary>
    public int CacheRecordsThresholdDefaultValue => 50;

    /// <summary>
    /// Environment key name for the minimum interval between repeated error logs from health-check connection verification.
    /// </summary>
    public string HealthCheckErrorLogIntervalKeyName => $"Streams.{CacheKeyword}.HealthCheckErrorLogInterval";

    /// <summary>
    /// Default value for health-check error log interval in milliseconds.
    /// </summary>
    public int HealthCheckErrorLogIntervalDefaultValue => 60 * 60 * 1000; // 1 hour in milliseconds

    /// <summary>
    /// Environment key name for the switch that batches the stream cache writes of concurrent entities
    /// into one connection and transaction (and set based statements) instead of one each. Only streams that use soft delete are batched.
    /// </summary>
    public string CacheBatchingEnabledKeyName => $"Streams.{CacheKeyword}.CacheBatching.Enabled";

    /// <summary>
    /// Default value for the stream cache write batching switch.
    /// </summary>
    public bool CacheBatchingEnabledDefaultValue => true;

    /// <summary>
    /// Environment key name for the maximum number of entities written to the stream cache in one batch.
    /// </summary>
    public string CacheBatchSizeKeyName => $"Streams.{CacheKeyword}.CacheBatching.BatchSize";

    /// <summary>
    /// Default value for the maximum number of entities written to the stream cache in one batch.
    /// </summary>
    public int CacheBatchSizeDefaultValue => 50;

    /// <summary>
    /// Environment key name for how long, in milliseconds, a batch of entities written to the stream cache waits for more
    /// entities before it is written. 0 writes what is there without waiting.
    /// </summary>
    public string CacheBatchTimeoutKeyName => $"Streams.{CacheKeyword}.CacheBatching.BatchTimeout";

    /// <summary>
    /// Default value for how long a batch of entities written to the stream cache waits for more entities, in milliseconds.
    /// </summary>
    public int CacheBatchTimeoutDefaultValue => 0;

    /// <summary>
    /// Environment key name for the number of threads that write batches of entities to the stream cache at the same time.
    /// </summary>
    public string CacheBatchOutputThreadsKeyName => $"Streams.{CacheKeyword}.CacheBatching.OutputThreads";

    /// <summary>
    /// Default value for the number of threads that write batches of entities to the stream cache at the same time.
    /// </summary>
    public int CacheBatchOutputThreadsDefaultValue => 10;

    /// <summary>
    /// Environment key name for how many times the write of an entity is retried when it fails with a transient SQL Server error
    /// (a timeout, a lost connection, a busy server and the like), before it is returned to the pipeline as a ReQueue. 0 turns retrying off.
    /// </summary>
    public string StoreRetryCountKeyName => $"Streams.{CacheKeyword}.StoreRetry.Count";

    /// <summary>
    /// Default value for how many times the write of an entity is retried.
    /// </summary>
    public int StoreRetryCountDefaultValue => 5;

    /// <summary>
    /// Environment key name for the delay, in milliseconds, before each retry of the write of an entity.
    /// </summary>
    public string StoreRetryDelayKeyName => $"Streams.{CacheKeyword}.StoreRetry.Delay";

    /// <summary>
    /// Default value for the delay before each retry of the write of an entity, in milliseconds.
    /// </summary>
    public int StoreRetryDelayDefaultValue => 30_000;

    /// <summary>
    /// Environment key name for the longest a read of the cache table may wait for the server when exporting.
    /// </summary>
    public string ExportCommandTimeoutKeyName => $"Streams.{CacheKeyword}.ExportCommandTimeout";

    /// <summary>
    /// Default value for the export command timeout in seconds. The SqlClient default of 30 seconds is too short when the
    /// database's IO is saturated, or when the read goes through history rows that are not exported.
    /// </summary>
    public int ExportCommandTimeoutDefaultValue => 10 * 60; // 10 minutes in seconds

    public string CacheBufferStrategyKeyName => $"Streams.{CacheKeyword}.CacheBufferStrategy";

    public string CacheBufferStrategyDefaultValue => nameof(BufferStrategy.Safe);

    public string EnableCustomCronKeyName => $"Streams.{CacheKeyword}.Scheduling.CustomCron.Enabled";

    public bool EnableCustomCronDefaultValue => false;

    protected abstract string CacheKeyword { get; }

    protected static IEnumerable<Control> GetAuthMethods(
        ApplicationContext applicationContext,
        bool isCustomFileNamePatternSupported = true,
        bool isArrayColumnOptionEnabled = false,
        bool isReducedFormats = false,
        bool isDeltaOptionEnabled = false,
        bool isForceStreamCache = false,
        bool isOutputFormatHidden = false)
    {
        string connectionString = null;
        if (applicationContext.System.ConnectionStrings.ConnectionStringExists(StreamCacheConnectionStringKey))
        {
            connectionString = applicationContext.System.ConnectionStrings.GetConnectionString(StreamCacheConnectionStringKey);
        }

        var utcExportHelpText = $"Files will be exported using {TimeZoneInfo.Utc.Id} time zone (offset {TimeZoneInfo.Utc.BaseUtcOffset:hh\\:mm})";

        var controls = new List<Control>();
        if (!isForceStreamCache)
        {
            controls.Add(new()
            {
                Name = IsStreamCacheEnabled,
                DisplayName = "Enable Stream Cache (Sync mode only)",
                Type = "checkbox",
                IsRequired = false,
            });
        };

        var streamCacheDependency = new ControlDisplayDependency
        {
            Name = IsStreamCacheEnabled,
            Operator = ControlDependencyOperator.Exists,
            UnfulfilledAction = ControlDependencyUnfulfilledAction.Hidden,
        };

        if (!isOutputFormatHidden)
        {
            controls.Add(new()
            {
                Name = OutputFormat,
                DisplayName = "Output Format",
                Type = "option",
                IsRequired = true,
                SourceType = ControlSourceType.Dynamic,
                Source = isReducedFormats
                        ? FileStorageExtendedConfigurationProvider.ReducedFormatsSourceName
                        : FileStorageExtendedConfigurationProvider.DefaultSourceName,
                DisplayDependencies = isForceStreamCache ? [] : [streamCacheDependency],
            });
        }

        if (!isForceStreamCache && string.IsNullOrWhiteSpace(connectionString))
        {
            controls.Add(
                new ()
                {
                    Name = StreamCacheConnectionString,
                    DisplayName = "Stream Cache Connection String (SQL Server)",
                    Type = "password",
                    IsRequired = false,
                });
        }

        controls.Add(
            new ()
            {
                Name = Schedule,
                DisplayName = "Export Schedule",
                Type = "option",
                Help = utcExportHelpText,
                IsRequired = true,
                SourceType = ControlSourceType.Dynamic,
                Source = FileStorageExtendedConfigurationProvider.DefaultSourceName,
                DisplayDependencies = isForceStreamCache ? [] : [streamCacheDependency],
            });

        var customScheduleDependency = new ControlDisplayDependency
        {
            Name = Schedule,
            Operator = ControlDependencyOperator.Equals,
            Value = CustomCronScheduleName,
            UnfulfilledAction = ControlDependencyUnfulfilledAction.Hidden,
        };

        controls.Add(
            new()
            {
                Name = CustomCron,
                DisplayName = "Custom Cron",
                Type = "input",
                Help = utcExportHelpText,
                IsRequired = true,
                DataDependencies = new[]
                {
                    new ControlDataDependency
                    {
                        Name = Schedule,
                    },
                },
                DisplayDependencies = isForceStreamCache
                    ? [ customScheduleDependency ]
                    : [ streamCacheDependency, customScheduleDependency ],
            });

        if (isCustomFileNamePatternSupported)
        {
            controls.Add(
                new()
                {
                    Name = FileNamePattern,
                    DisplayName = "File Name Pattern",
                    Type = "input",
                    Help = """
                       Specify a file name pattern for the export file, e.g. {StreamId}_{DataTime}.{OutputFormat}.
                       Available variables are {StreamId}, {DataTime}, {OutputFormat} and {ContainerName}.
                       Variables can also be formatted using formatString modifier. For more information, please refer to the documentation.
                       """,
                    IsRequired = false,
                    DisplayDependencies = isForceStreamCache ? [] : [ streamCacheDependency ],
                });
        }

        var parquetFormatDependency = new ControlDisplayDependency
        {
            Name = OutputFormat,
            Operator = ControlDependencyOperator.Equals,
            Value = OutputFormats.Parquet.ToLowerInvariant(),
            UnfulfilledAction = ControlDependencyUnfulfilledAction.Hidden,
        };
        if (isArrayColumnOptionEnabled)
        {
            controls.Add(
                new()
                {
                    Name = IsArrayColumnsEnabled,
                    DisplayName = "Exports Codes and Edges in array format",
                    Type = "checkbox",
                    IsRequired = false,
                    DisplayDependencies = isForceStreamCache
                    ? [ parquetFormatDependency ]
                    : [ streamCacheDependency, parquetFormatDependency ],
                });
        }
        if (isDeltaOptionEnabled)
        {
            controls.Add(
                new()
                {
                    Name = IsDeltaMode,
                    DisplayName = "Delta Mode",
                    Type = "checkbox",
                    Help = """
                       Only write changes since last export instead of all data
                       """,
                    IsRequired = false,
                    DisplayDependencies = isForceStreamCache
                    ? [ parquetFormatDependency ]
                    : [ streamCacheDependency, parquetFormatDependency],
                });
        }
        return controls;
    }
}
