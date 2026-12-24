/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

using FlinkNet.Annotations;
using FlinkNet.Util;

namespace FlinkNet.Api.Common.State;

/// <summary>
/// Configuration of state TTL logic.
///
/// <para>Note: The map state with TTL currently supports <c>null</c> user values only if the user
/// value serializer can handle <c>null</c> values. If the serializer does not support <c>null</c>
/// values, it can be wrapped with <see cref="Api.TypeUtils.Runtime.NullableSerializer{T}"/> at the
/// cost of an extra byte in the serialized form.</para>
///
/// <para>PORT NOTE: in C#, a property cannot have the same name as a nested type, so some of the
/// getters stay methods, such as <see cref="GetUpdateType"/>.</para>
/// </summary>
[PublicEvolving]
public sealed class StateTtlConfig
{
    // the longest TimeSpan stands in for Java's longest number of milliseconds, which does not fit into it
    public static readonly StateTtlConfig Disabled =
        NewBuilder(TimeSpan.MaxValue).SetUpdateType(UpdateType.Disabled).Build();

    /// <summary>
    /// This option value configures when to update last access timestamp which prolongs state TTL.
    /// </summary>
    [PublicEvolving]
    public enum UpdateType
    {
        /// <summary>TTL is disabled. State does not expire.</summary>
        Disabled,

        /// <summary>
        /// Last access timestamp is initialised when state is created and updated on every write
        /// operation.
        /// </summary>
        OnCreateAndWrite,

        /// <summary>The same as <see cref="OnCreateAndWrite"/> but also updated on read.</summary>
        OnReadAndWrite,
    }

    /// <summary>This option configures whether expired user value can be returned or not.</summary>
    [PublicEvolving]
    public enum StateVisibility
    {
        /// <summary>Return expired user value if it is not cleaned up yet.</summary>
        ReturnExpiredIfNotCleanedUp,

        /// <summary>Never return expired user value.</summary>
        NeverReturnExpired,
    }

    /// <summary>This option configures time scale to use for ttl.</summary>
    [PublicEvolving]
    public enum TtlTimeCharacteristic
    {
        /// <summary>Processing time.</summary>
        ProcessingTime,
    }

    private readonly UpdateType _updateType;
    private readonly StateVisibility _stateVisibility;
    private readonly TtlTimeCharacteristic _ttlTimeCharacteristic;
    private readonly CleanupStrategies _cleanupStrategies;

    private StateTtlConfig(
        UpdateType updateType,
        StateVisibility stateVisibility,
        TtlTimeCharacteristic ttlTimeCharacteristic,
        TimeSpan ttl,
        CleanupStrategies cleanupStrategies)
    {
        if (TimeUtils.ToMillis(ttl) <= 0)
        {
            throw new ArgumentException("TTL is expected to be positive.");
        }
        _updateType = updateType;
        _stateVisibility = stateVisibility;
        _ttlTimeCharacteristic = ttlTimeCharacteristic;
        TimeToLive = ttl;
        _cleanupStrategies = cleanupStrategies;
    }

    public UpdateType GetUpdateType() => _updateType;

    public StateVisibility GetStateVisibility() => _stateVisibility;

    public TimeSpan TimeToLive { get; }

    public TtlTimeCharacteristic GetTtlTimeCharacteristic() => _ttlTimeCharacteristic;

    public bool IsEnabled => _updateType != UpdateType.Disabled;

    public CleanupStrategies GetCleanupStrategies() => _cleanupStrategies;

    public override string ToString() =>
        "StateTtlConfig{"
            + "updateType="
            + _updateType
            + ", stateVisibility="
            + _stateVisibility
            + ", ttlTimeCharacteristic="
            + _ttlTimeCharacteristic
            + ", ttl="
            + TimeToLive
            + "}";

    public static Builder NewBuilder(TimeSpan ttl) => new(ttl);

    /// <summary>Creates a builder that starts with the settings of another configuration.</summary>
    public static Builder NewBuilder(StateTtlConfig config)
    {
        ArgumentNullException.ThrowIfNull(config);
        return new Builder(config);
    }

    /// <summary>
    /// Builder for the <see cref="StateTtlConfig"/>.
    ///
    /// <para>PORT NOTE: a builder can be used again after <see cref="Build"/>. In Java, that also changes
    /// the cleanup strategies of the configurations that it has already built.</para>
    /// </summary>
    [PublicEvolving]
    public sealed class Builder
    {
        private UpdateType _updateType = UpdateType.OnCreateAndWrite;
        private StateVisibility _stateVisibility = StateVisibility.NeverReturnExpired;
        private TtlTimeCharacteristic _ttlTimeCharacteristic = TtlTimeCharacteristic.ProcessingTime;
        private TimeSpan _ttl;
        private bool _isCleanupInBackground = true;
        private bool _isCleanupInFullSnapshot;
        private IncrementalCleanupStrategy? _incrementalCleanupStrategy;
        private RocksdbCompactFilterCleanupStrategy? _rocksdbCompactFilterCleanupStrategy;

        internal Builder(TimeSpan ttl) => _ttl = ttl;

        internal Builder(StateTtlConfig config)
        {
            _updateType = config._updateType;
            _stateVisibility = config._stateVisibility;
            _ttlTimeCharacteristic = config._ttlTimeCharacteristic;
            _ttl = config.TimeToLive;

            CleanupStrategies cleanupStrategies = config._cleanupStrategies;
            _isCleanupInBackground = cleanupStrategies.IsCleanupInBackground;
            _isCleanupInFullSnapshot = cleanupStrategies.InFullSnapshot;
            _incrementalCleanupStrategy = cleanupStrategies.ConfiguredIncrementalCleanupStrategy;
            _rocksdbCompactFilterCleanupStrategy = cleanupStrategies.RocksdbCompactFilterCleanupStrategy;
        }

        /// <summary>Sets the ttl update type.</summary>
        /// <param name="updateType">The ttl update type configures when to update last access timestamp
        /// which prolongs state TTL.</param>
        public Builder SetUpdateType(UpdateType updateType)
        {
            _updateType = updateType;
            return this;
        }

        public Builder UpdateTtlOnCreateAndWrite() => SetUpdateType(UpdateType.OnCreateAndWrite);

        public Builder UpdateTtlOnReadAndWrite() => SetUpdateType(UpdateType.OnReadAndWrite);

        /// <summary>Sets the state visibility.</summary>
        /// <param name="stateVisibility">The state visibility configures whether expired user value can
        /// be returned or not.</param>
        public Builder SetStateVisibility(StateVisibility stateVisibility)
        {
            _stateVisibility = stateVisibility;
            return this;
        }

        public Builder ReturnExpiredIfNotCleanedUp() =>
            SetStateVisibility(StateVisibility.ReturnExpiredIfNotCleanedUp);

        public Builder NeverReturnExpired() => SetStateVisibility(StateVisibility.NeverReturnExpired);

        /// <summary>Sets the time characteristic.</summary>
        /// <param name="ttlTimeCharacteristic">The time characteristic configures time scale to use for
        /// ttl.</param>
        public Builder SetTtlTimeCharacteristic(TtlTimeCharacteristic ttlTimeCharacteristic)
        {
            _ttlTimeCharacteristic = ttlTimeCharacteristic;
            return this;
        }

        public Builder UseProcessingTime() => SetTtlTimeCharacteristic(TtlTimeCharacteristic.ProcessingTime);

        /// <summary>Cleanup expired state in full snapshot on checkpoint.</summary>
        public Builder CleanupFullSnapshot()
        {
            _isCleanupInFullSnapshot = true;
            return this;
        }

        /// <summary>
        /// Cleanup expired state incrementally cleanup local state.
        ///
        /// <para>Upon every state access this cleanup strategy checks a bunch of state keys for
        /// expiration and cleans up expired ones. It keeps a lazy iterator through all keys with
        /// relaxed consistency if backend supports it. This way all keys should be regularly checked
        /// and cleaned eventually over time if any state is constantly being accessed.</para>
        ///
        /// <para>Additionally to the incremental cleanup upon state access, it can also run per every
        /// record. Caution: if there are a lot of registered states using this option, they all will
        /// be iterated for every record to check if there is something to cleanup.</para>
        ///
        /// <para>Note: if no access happens to this state or no records are processed in case of
        /// <paramref name="runCleanupForEveryRecord"/>, expired state will persist.</para>
        ///
        /// <para>Note: Time spent for the incremental cleanup increases record processing
        /// latency.</para>
        ///
        /// <para>Note: At the moment incremental cleanup is implemented only for Heap state backend.
        /// Setting it for RocksDB will have no effect.</para>
        ///
        /// <para>Note: If heap state backend is used with synchronous snapshotting, the global iterator
        /// keeps a copy of all keys while iterating because of its specific implementation which does
        /// not support concurrent modifications. Enabling of this feature will increase memory
        /// consumption then. Asynchronous snapshotting does not have this problem.</para>
        /// </summary>
        /// <param name="cleanupSize">max number of keys pulled from queue for clean up upon state touch
        /// for any key</param>
        /// <param name="runCleanupForEveryRecord">run incremental cleanup per each processed
        /// record</param>
        public Builder CleanupIncrementally(int cleanupSize, bool runCleanupForEveryRecord)
        {
            _incrementalCleanupStrategy =
                new IncrementalCleanupStrategy(cleanupSize, runCleanupForEveryRecord);
            return this;
        }

        /// <summary>
        /// Cleanup expired state while Rocksdb compaction is running.
        ///
        /// <para>RocksDB compaction filter will query current timestamp, used to check expiration, from
        /// Flink every time after processing <paramref name="queryTimeAfterNumEntries"/> number of state
        /// entries. Updating the timestamp more often can improve cleanup speed but it decreases
        /// compaction performance because it is a call from native code.</para>
        /// </summary>
        /// <param name="queryTimeAfterNumEntries">number of state entries to process by compaction filter
        /// before updating current timestamp</param>
        public Builder CleanupInRocksdbCompactFilter(long queryTimeAfterNumEntries) =>
            CleanupInRocksdbCompactFilter(
                queryTimeAfterNumEntries, RocksdbCompactFilterCleanupStrategy.DefaultPeriodicCompactionTime);

        /// <summary>
        /// Cleanup expired state while Rocksdb compaction is running.
        ///
        /// <para>RocksDB compaction filter will query current timestamp, used to check expiration, from
        /// Flink every time after processing <paramref name="queryTimeAfterNumEntries"/> number of state
        /// entries. Updating the timestamp more often can improve cleanup speed but it decreases
        /// compaction performance because it is a call from native code.</para>
        ///
        /// <para>Periodic compaction could speed up expired state entries cleanup, especially for state
        /// entries rarely accessed. Files older than this value will be picked up for compaction, and
        /// re-written to the same level as they were before. It makes sure a file goes through
        /// compaction filters periodically.</para>
        /// </summary>
        /// <param name="queryTimeAfterNumEntries">number of state entries to process by compaction filter
        /// before updating current timestamp</param>
        /// <param name="periodicCompactionTime">periodic compaction which could speed up expired state
        /// cleanup. 0 means turning off periodic compaction.</param>
        public Builder CleanupInRocksdbCompactFilter(
            long queryTimeAfterNumEntries, TimeSpan periodicCompactionTime)
        {
            _rocksdbCompactFilterCleanupStrategy =
                new RocksdbCompactFilterCleanupStrategy(queryTimeAfterNumEntries, periodicCompactionTime);
            return this;
        }

        /// <summary>
        /// Disable default cleanup of expired state in background (enabled by default).
        ///
        /// <para>If some specific cleanup is configured, e.g.
        /// <see cref="CleanupIncrementally(int, bool)"/> or
        /// <see cref="CleanupInRocksdbCompactFilter(long)"/> or
        /// <see cref="CleanupInRocksdbCompactFilter(long, TimeSpan)"/>, this setting does not disable
        /// it.</para>
        /// </summary>
        public Builder DisableCleanupInBackground()
        {
            _isCleanupInBackground = false;
            return this;
        }

        public Builder SetTimeToLive(TimeSpan ttl)
        {
            _ttl = ttl;
            return this;
        }

        /// <exception cref="ArgumentException">If the time to live is shorter than a
        /// millisecond.</exception>
        public StateTtlConfig Build() =>
            new(
                _updateType,
                _stateVisibility,
                _ttlTimeCharacteristic,
                _ttl,
                new CleanupStrategies(
                    _isCleanupInBackground,
                    _isCleanupInFullSnapshot,
                    _incrementalCleanupStrategy,
                    _rocksdbCompactFilterCleanupStrategy));
    }

    /// <summary>
    /// TTL cleanup strategies.
    ///
    /// <para>This class configures when to cleanup expired state with TTL. By default, state is always
    /// cleaned up on explicit read access if found expired. Currently cleanup of state full snapshot
    /// can be additionally activated.</para>
    /// </summary>
    [PublicEvolving]
    public sealed class CleanupStrategies
    {
        internal CleanupStrategies(
            bool isCleanupInBackground,
            bool inFullSnapshot,
            IncrementalCleanupStrategy? incrementalCleanupStrategy,
            RocksdbCompactFilterCleanupStrategy? rocksdbCompactFilterCleanupStrategy)
        {
            IsCleanupInBackground = isCleanupInBackground;
            InFullSnapshot = inFullSnapshot;
            ConfiguredIncrementalCleanupStrategy = incrementalCleanupStrategy;
            RocksdbCompactFilterCleanupStrategy = rocksdbCompactFilterCleanupStrategy;
        }

        public bool InFullSnapshot { get; }

        public bool IsCleanupInBackground { get; }

        /// <summary>The configured strategy, or the default one if there is none and expired state is
        /// cleaned up in the background; else null.</summary>
        public IncrementalCleanupStrategy? IncrementalCleanupStrategy =>
            ConfiguredIncrementalCleanupStrategy
                ?? (IsCleanupInBackground ? IncrementalCleanupStrategy.Default : null);

        internal IncrementalCleanupStrategy? ConfiguredIncrementalCleanupStrategy { get; }

        public bool InRocksdbCompactFilter =>
            IsCleanupInBackground || RocksdbCompactFilterCleanupStrategy != null;

        /// <summary>The configured strategy, or null if there is none.</summary>
        public RocksdbCompactFilterCleanupStrategy? RocksdbCompactFilterCleanupStrategy { get; }
    }

    /// <summary>Configuration of the incremental cleanup, see
    /// <see cref="Builder.CleanupIncrementally(int, bool)"/>.</summary>
    [PublicEvolving]
    public sealed class IncrementalCleanupStrategy
    {
        internal static readonly IncrementalCleanupStrategy Default = new(5, false);

        internal IncrementalCleanupStrategy(int cleanupSize, bool runCleanupForEveryRecord)
        {
            if (cleanupSize <= 0)
            {
                throw new ArgumentException(
                    "Number of incrementally cleaned up state entries should be positive.");
            }
            CleanupSize = cleanupSize;
            RunCleanupForEveryRecord = runCleanupForEveryRecord;
        }

        /// <summary>Max number of keys pulled from queue for clean up upon state touch for any
        /// key.</summary>
        public int CleanupSize { get; }

        /// <summary>Whether to run incremental cleanup per each processed record.</summary>
        public bool RunCleanupForEveryRecord { get; }
    }

    /// <summary>Configuration of cleanup strategy using custom compaction filter in
    /// RocksDB.</summary>
    [PublicEvolving]
    public sealed class RocksdbCompactFilterCleanupStrategy
    {
        internal static readonly TimeSpan DefaultPeriodicCompactionTime = TimeSpan.FromDays(30);

        internal RocksdbCompactFilterCleanupStrategy(
            long queryTimeAfterNumEntries, TimeSpan periodicCompactionTime)
        {
            QueryTimeAfterNumEntries = queryTimeAfterNumEntries;
            PeriodicCompactionTime = periodicCompactionTime;
        }

        /// <summary>
        /// Number of state entries to process by compaction filter before updating current
        /// timestamp.
        /// </summary>
        public long QueryTimeAfterNumEntries { get; }

        /// <summary>
        /// Periodic compaction could speed up expired state entries cleanup, especially for state
        /// entries rarely accessed. Files older than this value will be picked up for compaction, and
        /// re-written to the same level as they were before. It makes sure a file goes through
        /// compaction filters periodically. 0 means turning off periodic compaction.
        /// </summary>
        public TimeSpan PeriodicCompactionTime { get; }
    }
}
