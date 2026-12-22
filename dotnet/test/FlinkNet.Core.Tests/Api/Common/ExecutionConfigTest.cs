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

using FlinkNet.Api.Common;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Configuration;
using Xunit;

namespace FlinkNet.Tests.Api.Common;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>
/// Tests for <see cref="ExecutionConfig"/>.
///
/// <para>PORT NOTES: Java's tests for the registration of Kryo types use POJO types here, because
/// Kryo is not available in .NET. <c>testDisableGenericTypes</c> follows with
/// <c>GenericTypeInfo</c>. The expected values of the additional tests were recorded from the
/// Java class.</para>
/// </summary>
public class ExecutionConfigTest
{
    [Fact]
    public void TestDoubleTypeRegistration()
    {
        var config = new ExecutionConfig();

        foreach (Type type in new[] { typeof(double), typeof(int), typeof(double) })
        {
            ((SerializerConfigImpl)config.SerializerConfig).RegisterPojoType(type);
        }

        Assert.Equal([typeof(double), typeof(int)], config.SerializerConfig.RegisteredPojoTypes);
    }

    [Fact]
    public void TestConfigurationOfParallelism()
    {
        var config = new ExecutionConfig();

        // verify explicit change in parallelism
        config.SetParallelism(36);
        Assert.Equal(36, config.Parallelism);

        // verify that parallelism is reset to default flag value
        config.SetParallelism(ExecutionConfig.ParallelismDefault);
        Assert.Equal(ExecutionConfig.ParallelismDefault, config.Parallelism);

        // an unknown parallelism changes nothing
        config.SetParallelism(4).SetParallelism(ExecutionConfig.ParallelismUnknown);
        Assert.Equal(4, config.Parallelism);

        config.ResetParallelism();
        Assert.Equal(1, config.Parallelism);
        Assert.Empty(config.ToConfiguration().KeySet());
    }

    /// <summary>
    /// PORT NOTE: Java serializes the config object itself. The port passes its options on in text
    /// form, and the test covers every combination of the switches instead of a random one.
    /// </summary>
    [Fact]
    public void TestExecutionConfigSerialization()
    {
        for (int bits = 0; bits < 32; bits++)
        {
            bool closureCleanerEnabled = (bits & 1) != 0;
            bool forceAvroEnabled = (bits & 2) != 0;
            bool forceKryoEnabled = (bits & 4) != 0;
            bool disableGenericTypes = (bits & 8) != 0;
            bool objectReuseEnabled = (bits & 16) != 0;
            int parallelism = bits + 1;

            var config = new ExecutionConfig();
            _ = closureCleanerEnabled ? config.EnableClosureCleaner() : config.DisableClosureCleaner();
            _ = objectReuseEnabled ? config.EnableObjectReuse() : config.DisableObjectReuse();
            config.SetParallelism(parallelism);
            var serializerConfig = (SerializerConfigImpl)config.SerializerConfig;
            serializerConfig.SetForceAvro(forceAvroEnabled);
            serializerConfig.SetForceKryo(forceKryoEnabled);
            serializerConfig.SetGenericTypes(!disableGenericTypes);

            var copy = new ExecutionConfig();
            copy.Configure(Configuration.FromMap(config.ToConfiguration().ToMap()));

            Assert.Equal(config, copy);
            Assert.Equal(config.GetHashCode(), copy.GetHashCode());
            Assert.Equal(closureCleanerEnabled, copy.IsClosureCleanerEnabled);
            Assert.Equal(forceAvroEnabled, copy.SerializerConfig.IsForceAvroEnabled);
            Assert.Equal(forceKryoEnabled, copy.SerializerConfig.IsForceKryoEnabled);
            Assert.Equal(disableGenericTypes, copy.SerializerConfig.HasGenericTypesDisabled);
            Assert.Equal(objectReuseEnabled, copy.IsObjectReuseEnabled);
            Assert.Equal(parallelism, copy.Parallelism);
        }
    }

    [Fact]
    public void TestGlobalParametersNotNull()
    {
        var config = new ExecutionConfig();

        Assert.NotNull(config.GetGlobalJobParameters());
        Assert.Empty(config.GetGlobalJobParameters().ToMap());
        Assert.Throws<ArgumentNullException>(() => config.SetGlobalJobParameters(null!));
    }

    [Fact]
    public void TestGlobalParametersHashCode()
    {
        Assert.Equal(
            new ExecutionConfig().GetGlobalJobParameters().GetHashCode(),
            new ExecutionConfig().GetGlobalJobParameters().GetHashCode());
    }

    /// <summary>A configuration can be passed as job parameters; they compare by content.</summary>
    [Fact]
    public void TestConfigurationAsGlobalParameters()
    {
        Configuration parameters = FromStrings(("a", "b"), ("c d", "e, f"));
        var config = new ExecutionConfig();
        config.SetGlobalJobParameters(parameters);

        ExecutionConfig.GlobalJobParameters stored = config.GetGlobalJobParameters();
        Assert.Equal(new Dictionary<string, string> { ["a"] = "b", ["c d"] = "e, f" }, stored.ToMap());
        Assert.True(stored.Equals(parameters));
        Assert.False(stored.Equals(new ExecutionConfig.GlobalJobParameters()));

        var copy = new ExecutionConfig();
        copy.Configure(Configuration.FromMap(config.ToConfiguration().ToMap()));
        Assert.Equal(stored, copy.GetGlobalJobParameters());
        Assert.Equal(stored.GetHashCode(), copy.GetGlobalJobParameters().GetHashCode());
    }

    [Fact]
    public void TestReadingDefaultConfig()
    {
        var executionConfig = new ExecutionConfig();

        // mutate config according to configuration
        executionConfig.Configure(new Configuration());

        Assert.Equal(new ExecutionConfig(), executionConfig);
    }

    [Fact]
    public void TestDefaults()
    {
        var config = new ExecutionConfig();

        Assert.True(config.HasAutoGeneratedUIDsEnabled);
        Assert.Equal(200, config.AutoWatermarkInterval);
        Assert.Equal(ExecutionConfig.ClosureCleanerLevel.Recursive, config.GetClosureCleanerLevel());
        Assert.True(config.IsClosureCleanerEnabled);
        Assert.Equal(0, config.LatencyTrackingInterval);
        Assert.False(config.IsLatencyTrackingConfigured);
        Assert.True(config.IsPeriodicMaterializeEnabled);
        Assert.Equal(600_000, config.PeriodicMaterializeIntervalMillis);
        Assert.Equal(3, config.MaterializationMaxAllowedFailures);
        Assert.Equal(1, config.Parallelism);
        Assert.Equal(-1, config.MaxParallelism);
        Assert.False(config.IsObjectReuseEnabled);
        Assert.Equal(30_000, config.TaskCancellationInterval);
        Assert.Equal(180_000, config.TaskCancellationTimeout);
        Assert.False(config.IsUseSnapshotCompression);
        Assert.Null(config.SchedulerType);
        Assert.Equal(6000, config.AsyncStateTotalBufferSize);
        Assert.Equal(1000, config.AsyncStateActiveBufferSize);
        Assert.Equal(1000, config.AsyncStateActiveBufferTimeout);
        Assert.False(config.SerializerConfig.HasGenericTypesDisabled);
        Assert.False(config.SerializerConfig.IsForceKryoEnabled);
        Assert.False(config.SerializerConfig.IsForceAvroEnabled);
        Assert.Null(config.SerializerConfig.IsForceKryoAvroEnabled);
        Assert.Empty(config.ToConfiguration().KeySet());
    }

    /// <summary>The keys are the contract with existing configuration files, so they are spelled
    /// out here.</summary>
    [Fact]
    public void TestReadingEveryOption()
    {
        Configuration configuration = FromStrings(
            ("pipeline.auto-generate-uids", "false"),
            ("pipeline.auto-watermark-interval", "5 s"),
            ("pipeline.closure-cleaner-level", "TOP_LEVEL"),
            ("pipeline.global-job-parameters", "{a: b}"),
            ("metrics.latency.interval", "6 s"),
            ("state.changelog.periodic-materialize.enabled", "false"),
            ("state.changelog.periodic-materialize.interval", "7 s"),
            ("state.changelog.max-failures-allowed", "8"),
            ("pipeline.max-parallelism", "128"),
            ("parallelism.default", "9"),
            ("pipeline.object-reuse", "true"),
            ("task.cancellation.interval", "10 s"),
            ("task.cancellation.timeout", "11 s"),
            ("execution.checkpointing.snapshot-compression", "true"),
            ("restart-strategy.type", "fixed-delay"),
            ("restart-strategy.fixed-delay.attempts", "12"),
            ("jobmanager.scheduler", "Adaptive"),
            ("pipeline.generic-types", "false"),
            ("pipeline.force-kryo", "true"),
            ("pipeline.force-avro", "true"),
            ("pipeline.force-kryo-avro", "false"));

        var config = new ExecutionConfig();
        config.Configure(configuration);

        Assert.False(config.HasAutoGeneratedUIDsEnabled);
        Assert.Equal(5000, config.AutoWatermarkInterval);
        Assert.Equal(ExecutionConfig.ClosureCleanerLevel.TopLevel, config.GetClosureCleanerLevel());
        Assert.Equal("b", config.GetGlobalJobParameters().ToMap()["a"]);
        Assert.Equal(6000, config.LatencyTrackingInterval);
        Assert.True(config.IsLatencyTrackingConfigured);
        Assert.False(config.IsPeriodicMaterializeEnabled);
        Assert.Equal(7000, config.PeriodicMaterializeIntervalMillis);
        Assert.Equal(8, config.MaterializationMaxAllowedFailures);
        Assert.Equal(128, config.MaxParallelism);
        Assert.Equal(9, config.Parallelism);
        Assert.True(config.IsObjectReuseEnabled);
        Assert.Equal(10_000, config.TaskCancellationInterval);
        Assert.Equal(11_000, config.TaskCancellationTimeout);
        Assert.True(config.IsUseSnapshotCompression);
        Assert.Equal(JobManagerOptions.SchedulerType.Adaptive, config.SchedulerType);
        Assert.True(config.SerializerConfig.HasGenericTypesDisabled);
        Assert.True(config.SerializerConfig.IsForceKryoEnabled);
        Assert.True(config.SerializerConfig.IsForceAvroEnabled);
        Assert.False(config.SerializerConfig.IsForceKryoAvroEnabled);
        Assert.Equal(configuration.ToMap(), config.ToConfiguration().ToMap());
    }

    [Fact]
    public void TestReadingDeprecatedKeys()
    {
        var config = new ExecutionConfig();
        config.Configure(
            FromStrings(
                ("task.cancellation-interval", "1234 ms"),
                ("state.backend.changelog.periodic-materialize.enabled", "false"),
                ("state.backend.changelog.periodic-materialize.interval", "3 min"),
                ("state.backend.changelog.max-failures-allowed", "9"),
                ("restart-strategy", "none")));

        Assert.Equal(1234, config.TaskCancellationInterval);
        Assert.False(config.IsPeriodicMaterializeEnabled);
        Assert.Equal(180_000, config.PeriodicMaterializeIntervalMillis);
        Assert.Equal(9, config.MaterializationMaxAllowedFailures);
        Assert.Equal("none", config.ToConfiguration().Get(RestartStrategyOptions.RestartStrategy));
    }

    /// <summary>The options for asynchronous state are not read by <c>Configure</c> (as in Java),
    /// only from the configuration that the config is created on.</summary>
    [Fact]
    public void TestAsyncStateOptions()
    {
        Configuration configuration = FromStrings(
            ("execution.async-state.total-buffer-size", "1"),
            ("execution.async-state.active-buffer-size", "2"),
            ("execution.async-state.active-buffer-timeout", "3"));

        var configured = new ExecutionConfig();
        configured.Configure(configuration);
        Assert.Equal(new ExecutionConfig(), configured);

        var config = new ExecutionConfig(configuration);
        Assert.Equal(1, config.AsyncStateTotalBufferSize);
        Assert.Equal(2, config.AsyncStateActiveBufferSize);
        Assert.Equal(3, config.AsyncStateActiveBufferTimeout);

        config.SetAsyncStateTotalBufferSize(4)
            .SetAsyncStateActiveBufferSize(5)
            .SetAsyncStateActiveBufferTimeout(6);
        Assert.Equal(
            (4, 5, 6L),
            (config.AsyncStateTotalBufferSize,
                config.AsyncStateActiveBufferSize,
                config.AsyncStateActiveBufferTimeout));
    }

    [Fact]
    public void TestInvalidValuesAreRejected()
    {
        var config = new ExecutionConfig();
        const string parallelismMessage =
            "Parallelism must be at least one, or ExecutionConfig.ParallelismDefault (use system default).";

        AssertRejected(parallelismMessage, () => config.SetParallelism(0));
        AssertRejected(parallelismMessage, () => config.SetParallelism(-3));
        AssertRejected("The maximum parallelism must be greater than 0.", () => config.SetMaxParallelism(0));
        AssertRejected(
            "Auto watermark interval must not be negative.", () => config.SetAutoWatermarkInterval(-1));
        AssertRejected("Timeout needs to be >= 0.", () => config.SetTaskCancellationTimeout(-1));

        // the same checks apply to values from a configuration
        AssertRejected(
            parallelismMessage, () => config.Configure(FromStrings(("parallelism.default", "0"))));
        AssertRejected(
            "The maximum parallelism must be greater than 0.",
            () => config.Configure(FromStrings(("pipeline.max-parallelism", "-1"))));

        Assert.Equal(new ExecutionConfig(), config);

        static void AssertRejected(string message, Action action) =>
            Assert.Equal(message, Assert.Throws<ArgumentException>(action).Message);
    }

    /// <summary>
    /// Intervals are exact over the whole range of <see cref="TimeSpan"/>, which a conversion
    /// through <see cref="TimeSpan.FromMilliseconds(double)"/> would not be.
    /// </summary>
    [Fact]
    public void TestIntervalRange()
    {
        const long maxMillis = 922_337_203_685_477;
        var config = new ExecutionConfig();

        foreach (long millis in new[] { 0, 1, 999, 86_400_000, 900_719_925_474_097, maxMillis })
        {
            config.SetAutoWatermarkInterval(millis)
                .SetLatencyTrackingInterval(millis)
                .SetTaskCancellationInterval(millis)
                .SetTaskCancellationTimeout(millis);

            Assert.Equal(millis, config.AutoWatermarkInterval);
            Assert.Equal(millis, config.LatencyTrackingInterval);
            Assert.Equal(millis, config.TaskCancellationInterval);
            Assert.Equal(millis, config.TaskCancellationTimeout);
        }

        // negative values disable latency tracking
        config.SetLatencyTrackingInterval(-maxMillis);
        Assert.Equal(-maxMillis, config.LatencyTrackingInterval);

        // a TimeSpan cannot hold more; Java's Duration can
        Assert.Throws<ArgumentOutOfRangeException>(() => config.SetAutoWatermarkInterval(maxMillis + 1));
        Assert.Throws<ArgumentOutOfRangeException>(() => config.SetLatencyTrackingInterval(-maxMillis - 1));
        Assert.Throws<ArgumentOutOfRangeException>(() => config.SetTaskCancellationTimeout(long.MaxValue));
    }

    [Fact]
    public void TestLoadingRegisteredPojoTypesFromConfiguration()
    {
        var configFromConfiguration = new ExecutionConfig();

        // mutate config according to configuration
        configFromConfiguration.Configure(PojoTypesConfiguration());

        Assert.Equal(
            [typeof(ExecutionConfigTest), typeof(TestType)],
            configFromConfiguration.SerializerConfig.RegisteredPojoTypes);
    }

    [Theory]
    [InlineData(JobManagerOptions.SchedulerType.AdaptiveBatch)]
    [InlineData(JobManagerOptions.SchedulerType.Default)]
    [InlineData(JobManagerOptions.SchedulerType.Adaptive)]
    public void TestLoadingSchedulerTypeFromConfiguration(JobManagerOptions.SchedulerType schedulerType)
    {
        var configuration = new Configuration();
        configuration.Set(JobManagerOptions.Scheduler, schedulerType);

        var configFromConfiguration = new ExecutionConfig();
        configFromConfiguration.Configure(configuration);

        Assert.Equal(schedulerType, configFromConfiguration.SchedulerType);
    }

    [Fact]
    public void TestNotOverridingRegisteredPojoTypesWithDefaultsFromConfiguration()
    {
        var config = new ExecutionConfig();
        config.Configure(PojoTypesConfiguration());

        // mutate config according to configuration
        config.Configure(new Configuration());

        Assert.Equal(
            [typeof(ExecutionConfigTest), typeof(TestType)], config.SerializerConfig.RegisteredPojoTypes);
    }

    [Fact]
    public void TestNotOverridingRestartStrategiesWithDefaultsFromConfiguration()
    {
        var config = new ExecutionConfig();
        config.Configure(
            FromStrings(
                ("restart-strategy.type", "fixed-delay"),
                ("restart-strategy.fixed-delay.attempts", "10"),
                ("unrelated", "not copied")));

        // mutate config according to configuration
        config.Configure(new Configuration());

        // the settings of a strategy only count together with its type
        config.Configure(FromStrings(("restart-strategy.fixed-delay.attempts", "20")));

        Assert.Equal(
            new Dictionary<string, string>
            {
                ["restart-strategy.type"] = "fixed-delay",
                ["restart-strategy.fixed-delay.attempts"] = "10",
            },
            config.ToConfiguration().ToMap());
    }

    /// <summary>The config works on the configuration that it is created on, but hands out a
    /// copy.</summary>
    [Fact]
    public void TestSharedConfiguration()
    {
        Configuration configuration = FromStrings(("parallelism.default", "5"), ("unrelated", "x"));
        var config = new ExecutionConfig(configuration);

        config.SetParallelism(6);
        Assert.Equal(6, configuration.Get(CoreOptions.DefaultParallelism));

        config.ToConfiguration().Set(CoreOptions.DefaultParallelism, 7);
        Assert.Equal(6, config.Parallelism);
    }

    [Fact]
    public void TestEqualityIncludesRegisteredTypes()
    {
        var config = new ExecutionConfig();
        ((SerializerConfigImpl)config.SerializerConfig).RegisterPojoType(typeof(TestType));

        Assert.NotEqual(new ExecutionConfig(), config);
    }

    [Fact]
    public void TestToString()
    {
        Assert.Equal(
            "ExecutionConfig{configuration={parallelism.default=2}, serializerConfig="
                + "SerializerConfig{configuration={parallelism.default=2}, registeredPojoTypes=[],"
                + " registeredTypeFactories={}}}",
            new ExecutionConfig().SetParallelism(2).ToString());
    }

    private static Configuration FromStrings(params (string Key, string Value)[] entries) =>
        Configuration.FromMap(entries.ToDictionary(entry => entry.Key, entry => entry.Value));

    private static Configuration PojoTypesConfiguration() =>
        FromStrings(
            ("pipeline.serialization-config",
                "{'FlinkNet.Tests.Api.Common.ExecutionConfigTest, FlinkNet.Core.Tests': {type: pojo}, "
                    + "'FlinkNet.Tests.Api.Common.ExecutionConfigTest+TestType, FlinkNet.Core.Tests': {type: pojo}}"));

    private sealed class TestType;
}
