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
using FlinkNet.Configuration;
using FlinkNet.Core.Execution;
using Xunit;
using static FlinkNet.Configuration.CheckpointingOptions;
using static FlinkNet.Core.Execution.CheckpointingMode;
using Retention = FlinkNet.Configuration.ExternalizedCheckpointRetention;

namespace FlinkNet.Tests.Configuration;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Tests for the <see cref="CheckpointingOptions"/>.</summary>
public class CheckpointingOptionsTest
{
    private static readonly TimeSpan FiveSeconds = TimeSpan.FromSeconds(5);

    [Fact]
    public void TestIsCheckpointingEnabled()
    {
        // depends on the interval
        Assert.False(IsCheckpointingEnabled(new Configuration()));
        Assert.False(IsCheckpointingEnabled(Config(TimeSpan.Zero)));
        Assert.False(IsCheckpointingEnabled(Config(TimeSpan.FromMilliseconds(-1000))));
        Assert.True(IsCheckpointingEnabled(Config(FiveSeconds)));
        Assert.True(IsCheckpointingEnabled(Config(TimeSpan.FromMilliseconds(10))));

        // always disabled in batch mode
        Assert.False(IsCheckpointingEnabled(Config(FiveSeconds, runtimeMode: RuntimeExecutionMode.Batch)));
        Assert.True(IsCheckpointingEnabled(Config(FiveSeconds, runtimeMode: RuntimeExecutionMode.Streaming)));
        Assert.False(IsCheckpointingEnabled(Config(null, runtimeMode: RuntimeExecutionMode.Streaming)));
        Assert.True(IsCheckpointingEnabled(Config(FiveSeconds, runtimeMode: RuntimeExecutionMode.Automatic)));
    }

    /// <summary>The interval counts in milliseconds.</summary>
    [Fact]
    public void TestIntervalBelowOneMillisecond()
    {
        Assert.True(IsCheckpointingEnabled(Config(TimeSpan.FromMilliseconds(1))));
        Assert.False(IsCheckpointingEnabled(Config(TimeSpan.FromMilliseconds(1) - TimeSpan.FromTicks(1))));
    }

    [Fact]
    public void TestGetCheckpointingMode()
    {
        // at least once if checkpointing is disabled
        Assert.Equal(AtLeastOnce, GetCheckpointingMode(new Configuration()));

        // exactly once by default
        Assert.Equal(ExactlyOnce, GetCheckpointingMode(Config(FiveSeconds)));
        Assert.Equal(ExactlyOnce, GetCheckpointingMode(Config(FiveSeconds, ExactlyOnce)));
        Assert.Equal(AtLeastOnce, GetCheckpointingMode(Config(FiveSeconds, AtLeastOnce)));

        // always at least once in batch mode
        Assert.Equal(
            AtLeastOnce, GetCheckpointingMode(Config(FiveSeconds, ExactlyOnce, RuntimeExecutionMode.Batch)));
        Assert.Equal(
            ExactlyOnce, GetCheckpointingMode(Config(FiveSeconds, ExactlyOnce, RuntimeExecutionMode.Streaming)));
    }

    [Fact]
    public void TestIsUnalignedCheckpointEnabled()
    {
        // only with exactly once
        Assert.False(IsUnalignedCheckpointEnabled(Config(FiveSeconds, AtLeastOnce, unaligned: true)));
        Assert.False(IsUnalignedCheckpointEnabled(Config(FiveSeconds, ExactlyOnce)));
        Assert.False(IsUnalignedCheckpointEnabled(Config(FiveSeconds, ExactlyOnce, unaligned: false)));
        Assert.True(IsUnalignedCheckpointEnabled(Config(FiveSeconds, ExactlyOnce, unaligned: true)));

        // not if checkpointing is disabled
        Assert.False(IsUnalignedCheckpointEnabled(Config(null, unaligned: true)));
        Assert.False(
            IsUnalignedCheckpointEnabled(
                Config(FiveSeconds, ExactlyOnce, RuntimeExecutionMode.Batch, unaligned: true)));
    }

    [Fact]
    public void TestIsUnalignedCheckpointInterruptibleTimersEnabled()
    {
        // only if both options are enabled
        Assert.False(
            IsUnalignedCheckpointInterruptibleTimersEnabled(
                Config(FiveSeconds, ExactlyOnce, unaligned: false, interruptibleTimers: true)));
        Assert.False(
            IsUnalignedCheckpointInterruptibleTimersEnabled(
                Config(FiveSeconds, ExactlyOnce, unaligned: true, interruptibleTimers: false)));
        Assert.True(
            IsUnalignedCheckpointInterruptibleTimersEnabled(
                Config(FiveSeconds, ExactlyOnce, unaligned: true, interruptibleTimers: true)));

        // not if unaligned checkpoints cannot be used
        Assert.False(
            IsUnalignedCheckpointInterruptibleTimersEnabled(
                Config(FiveSeconds, AtLeastOnce, unaligned: true, interruptibleTimers: true)));
        Assert.False(
            IsUnalignedCheckpointInterruptibleTimersEnabled(
                Config(null, unaligned: true, interruptibleTimers: true)));
        Assert.False(
            IsUnalignedCheckpointInterruptibleTimersEnabled(
                Config(
                    FiveSeconds,
                    ExactlyOnce,
                    RuntimeExecutionMode.Batch,
                    unaligned: true,
                    interruptibleTimers: true)));
    }

    [Theory]
    [InlineData(null, null, false)]
    [InlineData(null, true, false)]
    [InlineData(true, null, false)]
    [InlineData(true, true, true)]
    [InlineData(false, true, false)]
    public void TestIsCheckpointingDuringRecoveryEnabled(
        bool? recoverOutputOnDownstream, bool? duringRecovery, bool expected)
    {
        var config = new Configuration();
        SetIfNotNull(config, UnalignedRecoverOutputOnDownstream, recoverOutputOnDownstream);
        SetIfNotNull(config, CheckpointingDuringRecoveryEnabled, duringRecovery);

        Assert.Equal(expected, IsCheckpointingDuringRecoveryEnabled(config));
    }

    [Fact]
    public void TestSettingsFromConfigurationFile()
    {
        Configuration config = Configuration.FromMap(
            new Dictionary<string, string>
            {
                ["execution.checkpointing.interval"] = "3 min",
                ["execution.checkpointing.mode"] = "AT_LEAST_ONCE",
                ["execution.checkpointing.externalized-checkpoint-retention"] = "retain_on_cancellation",
                ["execution.checkpointing.data-inline-threshold"] = "1 mb",
                ["execution.state-recovery.claim-mode"] = "CLAIM",
            });

        Assert.Equal(TimeSpan.FromMinutes(3), config.Get(CheckpointingInterval));
        Assert.Equal(AtLeastOnce, GetCheckpointingMode(config));
        Assert.Equal(
            Retention.RetainOnCancellation, config.Get(CheckpointingOptions.ExternalizedCheckpointRetention));
        Assert.Equal(MemorySize.OfMebiBytes(1), config.Get(FsSmallFileThreshold));
        Assert.Equal(RecoveryClaimMode.Claim, config.Get(StateRecoveryOptions.RestoreMode));
    }

    /// <summary>Configuration files have Java's names of the enum values.</summary>
    [Theory]
    [InlineData(typeof(CheckpointingMode), "EXACTLY_ONCE", "AT_LEAST_ONCE")]
    [InlineData(
        typeof(Retention),
        "DELETE_ON_CANCELLATION",
        "RETAIN_ON_CANCELLATION",
        "NO_EXTERNALIZED_CHECKPOINTS")]
    [InlineData(typeof(RecoveryClaimMode), "CLAIM", "NO_CLAIM", "LEGACY")]
    public void TestNamesInConfigurationFiles(Type type, params string[] names)
    {
        Enum[] values = Enum.GetValues(type).Cast<Enum>().ToArray();

        Assert.Equal(names, values.Select(ConfigurationUtils.ConvertToString));
        Assert.Equal(values, names.Select(name => ConfigurationUtils.ConvertToEnum(name, type)));
    }

    [Fact]
    public void TestDefaults()
    {
        Assert.Equal(CheckpointType.Configured, CheckpointTypes.Default);
        Assert.Equal(SavepointFormatType.Canonical, SavepointFormatTypes.Default);
        Assert.Equal(RecoveryClaimMode.NoClaim, RecoveryClaimModes.Default);
    }

    [Theory]
    [InlineData(typeof(Retention))]
    [InlineData(typeof(RecoveryClaimMode))]
    [InlineData(typeof(CheckpointType))]
    [InlineData(typeof(SavepointFormatType))]
    public void TestValuesHaveDescriptions(Type type) =>
        Assert.All(Enum.GetValues(type).Cast<Enum>(), value => Assert.NotNull(value.GetDescription()));

    /// <summary>The local backup is enabled together with the local recovery, unless it has its own
    /// setting.</summary>
    [Fact]
    public void TestLocalBackupFallsBackToLocalRecovery()
    {
        var config = new Configuration();
        Assert.False(config.Get(LocalBackupEnabled));

        config.Set(StateRecoveryOptions.LocalRecovery, true);
        Assert.True(config.Get(LocalBackupEnabled));

        config.Set(LocalBackupEnabled, false);
        Assert.False(config.Get(LocalBackupEnabled));
        Assert.True(config.Get(StateRecoveryOptions.LocalRecovery));

        // the old key enabled both
        config = Configuration.FromMap(
            new Dictionary<string, string> { ["state.backend.local-recovery"] = "true" });
        Assert.True(config.Get(LocalBackupEnabled));
        Assert.True(config.Get(StateRecoveryOptions.LocalRecovery));
    }

    [Fact]
    public void TestDeleteOnCancellation()
    {
        Assert.True(Retention.DeleteOnCancellation.DeleteOnCancellation());
        Assert.False(Retention.RetainOnCancellation.DeleteOnCancellation());
        Assert.False(Retention.NoExternalizedCheckpoints.DeleteOnCancellation());
    }

    private static Configuration Config(
        TimeSpan? interval,
        CheckpointingMode? mode = null,
        RuntimeExecutionMode? runtimeMode = null,
        bool? unaligned = null,
        bool? interruptibleTimers = null)
    {
        var config = new Configuration();
        SetIfNotNull(config, CheckpointingInterval, interval);
        SetIfNotNull(config, CheckpointingConsistencyMode, mode);
        SetIfNotNull(config, ExecutionOptions.RuntimeMode, runtimeMode);
        SetIfNotNull(config, EnableUnaligned, unaligned);
        SetIfNotNull(config, EnableUnalignedInterruptibleTimers, interruptibleTimers);
        return config;
    }

    private static void SetIfNotNull<T>(Configuration config, ConfigOption<T> option, T? value)
        where T : struct
    {
        if (value is T notNull)
        {
            config.Set(option, notNull);
        }
    }
}
