
namespace CluedIn.Connector.FileStorage.Common
{
    public interface IStorageConfigurationConstants : IConfigurationConstants
    {
        /// <summary>
        /// Environment key name for cache sync interval
        /// </summary>
        string CacheSyncIntervalKeyName { get; }

        /// <summary>
        /// Default value for Cache sync interval in milliseconds
        /// </summary>
        int CacheSyncIntervalDefaultValue { get; }

        /// <summary>
        /// Environment key name for cache records threshold
        /// </summary>
        string CacheRecordsThresholdKeyName { get; }

        /// <summary>
        /// Default value for Cache records threshold
        /// </summary>
        int CacheRecordsThresholdDefaultValue { get; }

        /// <summary>
        /// Environment key name for Cache buffer strategy
        /// </summary>
        string CacheBufferStrategyKeyName { get; }

        /// <summary>
        /// Default value for Cache buffer strategy
        /// </summary>
        string CacheBufferStrategyDefaultValue { get; }

        /// <summary>
        /// Environment key name for the minimum interval between repeated error logs from health-check connection verification.
        /// </summary>
        string HealthCheckErrorLogIntervalKeyName { get; }

        /// <summary>
        /// Default value for health-check error log interval in milliseconds.
        /// </summary>
        int HealthCheckErrorLogIntervalDefaultValue { get; }
        /// <summary>
        /// Environment key name for how many times the write of an entity is retried when it fails with a transient SQL Server error
        /// (a timeout, a lost connection, a busy server and the like), before it is returned to the pipeline as a ReQueue. 0 turns retrying off.
        /// </summary>
        string StoreRetryCountKeyName { get; }

        /// <summary>
        /// Default value for how many times the write of an entity is retried.
        /// </summary>
        int StoreRetryCountDefaultValue { get; }

        /// <summary>
        /// Environment key name for the delay, in milliseconds, before each retry of the write of an entity.
        /// </summary>
        string StoreRetryDelayKeyName { get; }

        /// <summary>
        /// Default value for the delay before each retry of the write of an entity, in milliseconds.
        /// </summary>
        int StoreRetryDelayDefaultValue { get; }

        /// <summary>
        /// Environment key name for the longest a read of the cache table may wait for the server when exporting.
        /// </summary>
        string ExportCommandTimeoutKeyName { get; }

        /// <summary>
        /// Default value for the export command timeout in seconds (0 waits without a limit).
        /// </summary>
        int ExportCommandTimeoutDefaultValue { get; }

        /// <summary>
        /// Environment key name for how long a write into the stream cache waits while an export asks the writers to slow down.
        /// </summary>
        string ThrottleStreamCacheWriteDelayKeyName { get; }

        /// <summary>
        /// Default value for the throttled write delay in milliseconds (0 doesn't delay).
        /// </summary>
        int ThrottleStreamCacheWriteDelayDefaultValue { get; }

        /// <summary>
        /// Environment key name for how long after an export's request the writes into the stream cache are delayed.
        /// </summary>
        string ThrottleStreamCacheDurationKeyName { get; }

        /// <summary>
        /// Default value for the throttle duration in milliseconds.
        /// </summary>
        int ThrottleStreamCacheDurationDefaultValue { get; }

        /// <summary>
        /// Environment key name for how often an export asks the writers into the stream cache to slow down.
        /// </summary>
        string ThrottleStreamCacheRequestIntervalKeyName { get; }

        /// <summary>
        /// Default value for the throttle request interval in milliseconds (0 doesn't ask).
        /// </summary>
        int ThrottleStreamCacheRequestIntervalDefaultValue { get; }
    }
}
