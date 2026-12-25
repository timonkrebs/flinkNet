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

using System.Collections.ObjectModel;
using System.Runtime.Serialization;
using FlinkNet.Annotations;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Configuration;
using FlinkNet.Util;

namespace FlinkNet.Api.Common;

// inside the namespace, so that it hides the namespace FlinkNet.Configuration
using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>
/// A config to define the behavior of the program execution. It allows to define (among other
/// options) the following settings:
///
/// <list type="bullet">
///   <item><description>The default parallelism of the program, i.e., how many parallel tasks to
///   use for all functions that do not define a specific value directly.</description></item>
///   <item><description>Enabling or disabling the "closure cleaner" (see
///   <see cref="ClosureCleanerLevel"/>).</description></item>
///   <item><description>The config allows to register types and serializers to increase the
///   efficiency of handling <em>generic types</em> and <em>POJOs</em>. This is usually only needed
///   when the functions return not only the types declared in their signature, but also subclasses
///   of those types.</description></item>
/// </list>
///
/// <para>PORT NOTES:</para>
/// <list type="bullet">
///   <item><description>Java's getters are properties. All setters stay methods, because most of
///   them return the config for chaining.</description></item>
///   <item><description><c>archive()</c>, which prepares the config for the web UI, follows with
///   the runtime.</description></item>
/// </list>
/// </summary>
[Public]
public class ExecutionConfig
{
    // NOTE TO IMPLEMENTERS:
    // Please do not add further fields to this class. Use the ConfigOption stack instead!
    // It is currently very tricky to keep this kind of POJO classes in sync with instances of
    // Configuration. Instances of Configuration are way easier to pass, layer, merge, restrict,
    // copy, filter, etc.
    // If the option is very crucial for the API, we can add a dedicated setter to
    // StreamExecutionEnvironment. Otherwise, introducing a ConfigOption should be enough.

    /// <summary>
    /// The flag value indicating use of the default parallelism. This value can be used to reset
    /// the parallelism back to the default state.
    /// </summary>
    public const int ParallelismDefault = -1;

    /// <summary>
    /// The flag value indicating an unknown or unset parallelism. This value is not a valid
    /// parallelism and indicates that the parallelism should remain unchanged.
    /// </summary>
    public const int ParallelismUnknown = -2;

    // --------------------------------------------------------------------------------------------

    /// <summary>
    /// In the long run, this field should be somehow merged with the <see cref="Configuration"/>
    /// from StreamExecutionEnvironment.
    /// </summary>
    private readonly Configuration _configuration;

    [Internal]
    public ISerializerConfig SerializerConfig { get; }

    public ExecutionConfig()
        : this(new Configuration())
    {
    }

    [Internal]
    public ExecutionConfig(Configuration configuration)
    {
        ArgumentNullException.ThrowIfNull(configuration);
        _configuration = configuration;
        SerializerConfig = new SerializerConfigImpl(configuration);
    }

    /// <summary>
    /// Enables the ClosureCleaner. This analyzes user code functions and sets fields to null that
    /// are not used. This will in most cases make closures or anonymous inner classes serializable
    /// that where not serializable due to some Scala or Java implementation artifact. User code
    /// must be serializable because it needs to be sent to worker nodes.
    /// </summary>
    public ExecutionConfig EnableClosureCleaner() =>
        SetClosureCleanerLevel(ClosureCleanerLevel.Recursive);

    /// <summary>Disables the ClosureCleaner.</summary>
    /// <seealso cref="EnableClosureCleaner"/>
    public ExecutionConfig DisableClosureCleaner() =>
        SetClosureCleanerLevel(ClosureCleanerLevel.None);

    /// <summary>Returns whether the ClosureCleaner is enabled.</summary>
    /// <seealso cref="EnableClosureCleaner"/>
    public bool IsClosureCleanerEnabled => GetClosureCleanerLevel() != ClosureCleanerLevel.None;

    /// <summary>
    /// Configures the closure cleaner. Please see <see cref="ClosureCleanerLevel"/> for details on
    /// the different settings.
    /// </summary>
    public ExecutionConfig SetClosureCleanerLevel(ClosureCleanerLevel level)
    {
        _configuration.Set(PipelineOptions.ClosureCleanerLevel, level);
        return this;
    }

    /// <summary>Returns the configured <see cref="ClosureCleanerLevel"/>.</summary>
    public ClosureCleanerLevel GetClosureCleanerLevel() =>
        _configuration.Get(PipelineOptions.ClosureCleanerLevel);

    /// <summary>
    /// Sets the interval of the automatic watermark emission. Watermarks are used throughout the
    /// streaming system to keep track of the progress of time. They are used, for example, for time
    /// based windowing.
    ///
    /// <para>Setting an interval of <c>0</c> will disable periodic watermark emission.</para>
    /// </summary>
    /// <param name="interval">The interval between watermarks in milliseconds.</param>
    [PublicEvolving]
    public ExecutionConfig SetAutoWatermarkInterval(long interval)
    {
        if (interval < 0)
        {
            throw new ArgumentException("Auto watermark interval must not be negative.");
        }
        return SetAutoWatermarkInterval(TimeUtils.FromMillis(interval));
    }

    private ExecutionConfig SetAutoWatermarkInterval(TimeSpan autoWatermarkInterval)
    {
        _configuration.Set(PipelineOptions.AutoWatermarkInterval, autoWatermarkInterval);
        return this;
    }

    /// <summary>Returns the interval of the automatic watermark emission in milliseconds.</summary>
    /// <seealso cref="SetAutoWatermarkInterval(long)"/>
    [PublicEvolving]
    public long AutoWatermarkInterval =>
        TimeUtils.ToMillis(_configuration.Get(PipelineOptions.AutoWatermarkInterval));

    /// <summary>
    /// Interval for sending latency tracking marks from the sources to the sinks. Flink will send
    /// latency tracking marks from the sources at the specified interval.
    ///
    /// <para>Setting a tracking interval &lt;= 0 disables the latency tracking.</para>
    /// </summary>
    /// <param name="interval">Interval in milliseconds.</param>
    [PublicEvolving]
    public ExecutionConfig SetLatencyTrackingInterval(long interval)
    {
        _configuration.Set(MetricOptions.LatencyInterval, TimeUtils.FromMillis(interval));
        return this;
    }

    /// <summary>Returns the latency tracking interval in milliseconds.</summary>
    [PublicEvolving]
    public long LatencyTrackingInterval =>
        TimeUtils.ToMillis(_configuration.Get(MetricOptions.LatencyInterval));

    [Internal]
    public bool IsLatencyTrackingConfigured =>
        _configuration.TryGet(MetricOptions.LatencyInterval, out _);

    [Internal]
    public bool IsPeriodicMaterializeEnabled =>
        _configuration.Get(StateChangelogOptions.PeriodicMaterializationEnabled);

    [Internal]
    public void EnablePeriodicMaterialize(bool enabled) =>
        _configuration.Set(StateChangelogOptions.PeriodicMaterializationEnabled, enabled);

    [Internal]
    public long PeriodicMaterializeIntervalMillis =>
        TimeUtils.ToMillis(_configuration.Get(StateChangelogOptions.PeriodicMaterializationInterval));

    [Internal]
    public void SetPeriodicMaterializeIntervalMillis(TimeSpan periodicMaterializeInterval) =>
        _configuration.Set(
            StateChangelogOptions.PeriodicMaterializationInterval, periodicMaterializeInterval);

    [Internal]
    public int MaterializationMaxAllowedFailures =>
        _configuration.Get(StateChangelogOptions.MaterializationMaxFailuresAllowed);

    [Internal]
    public void SetMaterializationMaxAllowedFailures(int materializationMaxAllowedFailures) =>
        _configuration.Set(
            StateChangelogOptions.MaterializationMaxFailuresAllowed, materializationMaxAllowedFailures);

    /// <summary>
    /// Gets the parallelism with which operation are executed by default. Operations can
    /// individually override this value to use a specific parallelism.
    ///
    /// <para>Other operations may need to run with a different parallelism - for example calling a
    /// reduce operation over the entire data set will involve an operation that runs with a
    /// parallelism of one (the final reduce to the single result value).</para>
    /// </summary>
    /// <value>The parallelism used by operations, unless they override that value. This is
    /// <see cref="ParallelismDefault"/> if the environment's default parallelism should be
    /// used.</value>
    public int Parallelism => _configuration.Get(CoreOptions.DefaultParallelism);

    /// <summary>
    /// Sets the parallelism for operations executed through this environment. Setting a parallelism
    /// of x here will cause all operators (such as join, map, reduce) to run with x parallel
    /// instances.
    ///
    /// <para>This method overrides the default parallelism for this environment. The local
    /// execution environment uses by default a value equal to the number of hardware contexts (CPU
    /// cores / threads). When executing the program via the command line client, the default
    /// parallelism is the one configured for that setup.</para>
    /// </summary>
    /// <param name="parallelism">The parallelism to use</param>
    public ExecutionConfig SetParallelism(int parallelism)
    {
        if (parallelism != ParallelismUnknown)
        {
            if (parallelism < 1 && parallelism != ParallelismDefault)
            {
                throw new ArgumentException(
                    "Parallelism must be at least one, or ExecutionConfig.ParallelismDefault (use system default).");
            }
            _configuration.Set(CoreOptions.DefaultParallelism, parallelism);
        }
        return this;
    }

    [Internal]
    public void ResetParallelism() => _configuration.RemoveConfig(CoreOptions.DefaultParallelism);

    /// <summary>
    /// Gets the maximum degree of parallelism defined for the program.
    ///
    /// <para>The maximum degree of parallelism specifies the upper limit for dynamic scaling. It
    /// also defines the number of key groups used for partitioned state.</para>
    /// </summary>
    /// <value>Maximum degree of parallelism</value>
    [PublicEvolving]
    public int MaxParallelism => _configuration.Get(PipelineOptions.MaxParallelism);

    /// <summary>
    /// Sets the maximum degree of parallelism defined for the program.
    ///
    /// <para>The maximum degree of parallelism specifies the upper limit for dynamic scaling. It
    /// also defines the number of key groups used for partitioned state.</para>
    /// </summary>
    /// <param name="maxParallelism">Maximum degree of parallelism to be used for the
    /// program.</param>
    [PublicEvolving]
    public void SetMaxParallelism(int maxParallelism)
    {
        if (maxParallelism <= 0)
        {
            throw new ArgumentException("The maximum parallelism must be greater than 0.");
        }
        _configuration.Set(PipelineOptions.MaxParallelism, maxParallelism);
    }

    /// <summary>
    /// Gets the interval (in milliseconds) between consecutive attempts to cancel a running task.
    /// </summary>
    public long TaskCancellationInterval =>
        TimeUtils.ToMillis(_configuration.Get(TaskManagerOptions.TaskCancellationInterval));

    /// <summary>
    /// Sets the configuration parameter specifying the interval (in milliseconds) between
    /// consecutive attempts to cancel a running task.
    /// </summary>
    /// <param name="interval">the interval (in milliseconds).</param>
    public ExecutionConfig SetTaskCancellationInterval(long interval)
    {
        _configuration.Set(TaskManagerOptions.TaskCancellationInterval, TimeUtils.FromMillis(interval));
        return this;
    }

    /// <summary>
    /// Returns the timeout (in milliseconds) after which an ongoing task cancellation leads to a
    /// fatal TaskManager error.
    ///
    /// <para>The value <c>0</c> means that the timeout is disabled. In this case a stuck
    /// cancellation will not lead to a fatal error.</para>
    /// </summary>
    [PublicEvolving]
    public long TaskCancellationTimeout =>
        TimeUtils.ToMillis(_configuration.Get(TaskManagerOptions.TaskCancellationTimeout));

    /// <summary>
    /// Sets the timeout (in milliseconds) after which an ongoing task cancellation is considered
    /// failed, leading to a fatal TaskManager error.
    ///
    /// <para>The cluster default is configured via
    /// <see cref="TaskManagerOptions.TaskCancellationTimeout"/>.</para>
    ///
    /// <para>The value <c>0</c> disables the timeout. In this case a stuck cancellation will not
    /// lead to a fatal error.</para>
    /// </summary>
    /// <param name="timeout">The task cancellation timeout (in milliseconds).</param>
    [PublicEvolving]
    public ExecutionConfig SetTaskCancellationTimeout(long timeout)
    {
        if (timeout < 0)
        {
            throw new ArgumentException("Timeout needs to be >= 0.");
        }
        _configuration.Set(TaskManagerOptions.TaskCancellationTimeout, TimeUtils.FromMillis(timeout));
        return this;
    }

    /// <summary>Returns the configured scheduler, or null if none is configured.</summary>
    [Internal]
    public JobManagerOptions.SchedulerType? SchedulerType =>
        _configuration.TryGet(JobManagerOptions.Scheduler, out JobManagerOptions.SchedulerType type)
            ? type
            : null;

    /// <summary>Enables the Flink runtime to auto-generate UID's for operators.</summary>
    /// <seealso cref="DisableAutoGeneratedUIDs"/>
    public void EnableAutoGeneratedUIDs() => SetAutoGeneratedUids(true);

    /// <summary>
    /// Disables auto-generated UIDs. Forces users to manually specify UIDs on DataStream
    /// applications.
    ///
    /// <para>It is highly recommended that users specify UIDs before deploying to production since
    /// they are used to match state in savepoints to operators in a job. Because auto-generated
    /// ID's are likely to change when modifying a job, specifying custom IDs allow an application to
    /// evolve overtime without discarding state.</para>
    /// </summary>
    public void DisableAutoGeneratedUIDs() => SetAutoGeneratedUids(false);

    private void SetAutoGeneratedUids(bool autoGeneratedUids) =>
        _configuration.Set(PipelineOptions.AutoGenerateUids, autoGeneratedUids);

    /// <summary>
    /// Checks whether auto generated UIDs are supported.
    ///
    /// <para>Auto generated UIDs are enabled by default.</para>
    /// </summary>
    /// <seealso cref="EnableAutoGeneratedUIDs"/>
    /// <seealso cref="DisableAutoGeneratedUIDs"/>
    public bool HasAutoGeneratedUIDsEnabled => _configuration.Get(PipelineOptions.AutoGenerateUids);

    /// <summary>
    /// Enables reusing objects that Flink internally uses for deserialization and passing data to
    /// user-code functions. Keep in mind that this can lead to bugs when the user-code function of
    /// an operation is not aware of this behaviour.
    /// </summary>
    public ExecutionConfig EnableObjectReuse() => SetObjectReuse(true);

    /// <summary>
    /// Disables reusing objects that Flink internally uses for deserialization and passing data to
    /// user-code functions.
    /// </summary>
    /// <seealso cref="EnableObjectReuse"/>
    public ExecutionConfig DisableObjectReuse() => SetObjectReuse(false);

    private ExecutionConfig SetObjectReuse(bool objectReuse)
    {
        _configuration.Set(PipelineOptions.ObjectReuse, objectReuse);
        return this;
    }

    /// <summary>Returns whether object reuse has been enabled or disabled.</summary>
    /// <seealso cref="EnableObjectReuse"/>
    public bool IsObjectReuseEnabled => _configuration.Get(PipelineOptions.ObjectReuse);

    public GlobalJobParameters GetGlobalJobParameters() =>
        new MapBasedJobParameters(
            _configuration.TryGet(
                PipelineOptions.GlobalJobParameters, out IDictionary<string, string>? parameters)
                ? parameters
                : ReadOnlyDictionary<string, string>.Empty);

    /// <summary>Register a custom, serializable user configuration object.</summary>
    /// <param name="globalJobParameters">Custom user configuration object</param>
    public void SetGlobalJobParameters(GlobalJobParameters globalJobParameters)
    {
        if (globalJobParameters is null)
        {
            throw new ArgumentNullException(
                nameof(globalJobParameters), "globalJobParameters shouldn't be null");
        }
        SetGlobalJobParameters(globalJobParameters.ToMap());
    }

    private void SetGlobalJobParameters(IDictionary<string, string> parameters) =>
        _configuration.Set(PipelineOptions.GlobalJobParameters, parameters);

    public bool IsUseSnapshotCompression => _configuration.Get(ExecutionOptions.SnapshotCompression);

    public void SetUseSnapshotCompression(bool useSnapshotCompression) =>
        _configuration.Set(ExecutionOptions.SnapshotCompression, useSnapshotCompression);

    // --------------------------------------------------------------------------------------------
    //  Asynchronous execution configurations
    // --------------------------------------------------------------------------------------------

    [Experimental]
    public int AsyncStateTotalBufferSize =>
        _configuration.Get(ExecutionOptions.AsyncStateTotalBufferSize);

    [Experimental]
    public ExecutionConfig SetAsyncStateTotalBufferSize(int limit)
    {
        _configuration.Set(ExecutionOptions.AsyncStateTotalBufferSize, limit);
        return this;
    }

    [Experimental]
    public int AsyncStateActiveBufferSize =>
        _configuration.Get(ExecutionOptions.AsyncStateActiveBufferSize);

    [Experimental]
    public ExecutionConfig SetAsyncStateActiveBufferSize(int bufferSize)
    {
        _configuration.Set(ExecutionOptions.AsyncStateActiveBufferSize, bufferSize);
        return this;
    }

    [Experimental]
    public long AsyncStateActiveBufferTimeout =>
        _configuration.Get(ExecutionOptions.AsyncStateActiveBufferTimeout);

    [Experimental]
    public ExecutionConfig SetAsyncStateActiveBufferTimeout(long timeout)
    {
        _configuration.Set(ExecutionOptions.AsyncStateActiveBufferTimeout, timeout);
        return this;
    }

    public override bool Equals(object? obj) =>
        obj is ExecutionConfig other
            && _configuration.Equals(other._configuration)
            && SerializerConfig.Equals(other.SerializerConfig);

    public override int GetHashCode() => HashCode.Combine(_configuration, SerializerConfig);

    public override string ToString() =>
        "ExecutionConfig{configuration=" + _configuration + ", serializerConfig=" + SerializerConfig + "}";

    // ------------------------------ Utilities  ----------------------------------

    /// <summary>
    /// Abstract class for a custom user configuration object registered at the execution config.
    ///
    /// <para>This user config is accessible at runtime through the execution config of the runtime
    /// context.</para>
    /// </summary>
    public class GlobalJobParameters
    {
        /// <summary>
        /// Convert UserConfig into a string map representation. This can be used by the runtime,
        /// for example for presenting the user config in the web frontend.
        /// </summary>
        /// <returns>Key/Value representation of the UserConfig</returns>
        public virtual IDictionary<string, string> ToMap() => ReadOnlyDictionary<string, string>.Empty;

        public override bool Equals(object? obj) => obj is not null && GetType() == obj.GetType();

        public override int GetHashCode() => 1;
    }

    /// <summary>
    /// Configuration settings for the closure cleaner.
    ///
    /// <para>PORT NOTE: the closure cleaner removes references that keep Java from serializing
    /// (anonymous) functions. The port has none, so the setting is kept for existing configurations
    /// but has no effect.</para>
    /// </summary>
    public enum ClosureCleanerLevel
    {
        /// <summary>Disables the closure cleaner completely.</summary>
        [EnumMember(Value = "NONE")]
        [EnumDescription("Disables the closure cleaner completely.")]
        None,

        /// <summary>Cleans only the top-level class without recursing into fields.</summary>
        [EnumMember(Value = "TOP_LEVEL")]
        [EnumDescription("Cleans only the top-level class without recursing into fields.")]
        TopLevel,

        /// <summary>Cleans all fields recursively.</summary>
        [EnumMember(Value = "RECURSIVE")]
        [EnumDescription("Cleans all fields recursively.")]
        Recursive,
    }

    /// <summary>
    /// Sets all relevant options contained in the <see cref="IReadableConfig"/> such as e.g.
    /// <see cref="PipelineOptions.ClosureCleanerLevel"/>.
    ///
    /// <para>It will change the value of a setting only if a corresponding option was set in the
    /// <paramref name="configuration"/>. If a key is not present, the current value of a field will
    /// remain untouched.</para>
    /// </summary>
    /// <param name="configuration">a configuration to read the values from</param>
    public void Configure(IReadableConfig configuration)
    {
        ArgumentNullException.ThrowIfNull(configuration);

        configuration.IfPresent(PipelineOptions.AutoGenerateUids, SetAutoGeneratedUids);
        configuration.IfPresent(
            PipelineOptions.AutoWatermarkInterval, interval => SetAutoWatermarkInterval(interval));
        configuration.IfPresent(
            PipelineOptions.ClosureCleanerLevel, level => SetClosureCleanerLevel(level));
        configuration.IfPresent(PipelineOptions.GlobalJobParameters, SetGlobalJobParameters);

        configuration.IfPresent(
            MetricOptions.LatencyInterval,
            interval => SetLatencyTrackingInterval(TimeUtils.ToMillis(interval)));

        configuration.IfPresent(
            StateChangelogOptions.PeriodicMaterializationEnabled, EnablePeriodicMaterialize);
        configuration.IfPresent(
            StateChangelogOptions.PeriodicMaterializationInterval, SetPeriodicMaterializeIntervalMillis);
        configuration.IfPresent(
            StateChangelogOptions.MaterializationMaxFailuresAllowed, SetMaterializationMaxAllowedFailures);

        configuration.IfPresent(PipelineOptions.MaxParallelism, SetMaxParallelism);
        configuration.IfPresent(
            CoreOptions.DefaultParallelism, parallelism => SetParallelism(parallelism));
        configuration.IfPresent(PipelineOptions.ObjectReuse, reuse => SetObjectReuse(reuse));
        configuration.IfPresent(
            TaskManagerOptions.TaskCancellationInterval,
            interval => SetTaskCancellationInterval(TimeUtils.ToMillis(interval)));
        configuration.IfPresent(
            TaskManagerOptions.TaskCancellationTimeout,
            timeout => SetTaskCancellationTimeout(TimeUtils.ToMillis(timeout)));
        configuration.IfPresent(ExecutionOptions.SnapshotCompression, SetUseSnapshotCompression);
        configuration.IfPresent(
            RestartStrategyOptions.RestartStrategy, _ => SetRestartStrategy(configuration));

        configuration.IfPresent(
            JobManagerOptions.Scheduler, type => _configuration.Set(JobManagerOptions.Scheduler, type));

        SerializerConfig.Configure(configuration);
    }

    private void SetRestartStrategy(IReadableConfig configuration)
    {
        Dictionary<string, string> restartStrategyEntries =
            configuration.ToMap()
                .Where(
                    entry => entry.Key.StartsWith(
                        RestartStrategyOptions.RestartStrategyConfigPrefix, StringComparison.Ordinal))
                .ToDictionary(entry => entry.Key, entry => entry.Value);
        _configuration.AddAll(Configuration.FromMap(restartStrategyEntries));
    }

    /// <summary>Returns a copy of the internal configuration. Note it is missing the types that are
    /// registered in the <see cref="SerializerConfig"/>.</summary>
    [Internal]
    public Configuration ToConfiguration() => new(_configuration);

    private sealed class MapBasedJobParameters(IDictionary<string, string> properties)
        : GlobalJobParameters
    {
        public override IDictionary<string, string> ToMap() => properties;

        public override bool Equals(object? obj) =>
            obj is GlobalJobParameters other && JavaPrimitives.ObjectEquals(properties, other.ToMap());

        public override int GetHashCode() =>
            HashCode.Combine(base.GetHashCode(), JavaPrimitives.ObjectHashCode(properties));
    }
}
