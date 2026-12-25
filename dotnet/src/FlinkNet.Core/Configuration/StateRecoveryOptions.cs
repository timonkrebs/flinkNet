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
using FlinkNet.Annotations.Docs;
using FlinkNet.Core.Execution;
using DescriptionDoc = FlinkNet.Configuration.Description.Description;

namespace FlinkNet.Configuration;

/// <summary>
/// The <see cref="ConfigOption{T}">configuration options</see> used when restoring state from a savepoint or
/// a checkpoint.
/// </summary>
[PublicEvolving]
public static class StateRecoveryOptions
{
    // PORT NOTE: the descriptions have the spaces that are wrong in Java's.

    /// <summary>The path to a savepoint that will be used to bootstrap the pipeline's state.</summary>
    public static readonly ConfigOption<string> SavepointPath =
        ConfigOptions.Key("execution.state-recovery.path")
            .StringType()
            .NoDefaultValue()
            .WithDeprecatedKeys("execution.savepoint.path")
            .WithDescription(
                "Path to a savepoint to restore the job from (for example hdfs:///flink/savepoint-1537).");

    /// <summary>
    /// A flag indicating if we allow Flink to skip savepoint state that cannot be restored, e.g. because the
    /// corresponding operator has been removed.
    /// </summary>
    public static readonly ConfigOption<bool> SavepointIgnoreUnclaimedState =
        ConfigOptions.Key("execution.state-recovery.ignore-unclaimed-state")
            .BooleanType()
            .DefaultValue(false)
            .WithDeprecatedKeys("execution.savepoint.ignore-unclaimed-state")
            .WithDescription(
                "Allow to skip savepoint state that cannot be restored. Allow this if you removed an "
                    + "operator from your pipeline after the savepoint was triggered.");

    /// <summary>
    /// Describes the mode how Flink should restore from the given savepoint or retained checkpoint.
    /// </summary>
    public static readonly ConfigOption<RecoveryClaimMode> RestoreMode =
        ConfigOptions.Key("execution.state-recovery.claim-mode")
            .EnumType<RecoveryClaimMode>()
            .DefaultValue(RecoveryClaimModes.Default)
            .WithDeprecatedKeys("execution.savepoint-restore-mode")
            .WithDescription(
                "Describes the mode how Flink should restore from the given savepoint or retained "
                    + "checkpoint.");

    /// <summary>
    /// Access to this option is officially only supported via
    /// <c>CheckpointConfig.EnableApproximateLocalRecovery</c>, but there is no good reason behind this.
    /// </summary>
    [Internal]
    [Documentation.ExcludeFromDocumentation]
    public static readonly ConfigOption<bool> ApproximateLocalRecovery =
        ConfigOptions.Key("execution.state-recovery.approximate-local-recovery")
            .BooleanType()
            .DefaultValue(false)
            .WithDeprecatedKeys("execution.checkpointing.approximate-local-recovery")
            .WithDescription("Flag to enable approximate local recovery.");

    public static readonly ConfigOption<long> CheckpointIdOfIgnoredInFlightData =
        ConfigOptions.Key("execution.state-recovery.without-channel-state.checkpoint-id")
            .LongType()
            .DefaultValue(-1L)
            .WithDeprecatedKeys("execution.checkpointing.recover-without-channel-state.checkpoint-id")
            .WithDescription(
                DescriptionDoc.Builder()
                    .Text(
                        "Checkpoint id for which in-flight data should be ignored in case of the recovery "
                            + "from this checkpoint.")
                    .LineBreak()
                    .LineBreak()
                    .Text(
                        "It is better to keep this value empty until there is explicit needs to restore from "
                            + "the specific checkpoint without in-flight data.")
                    .LineBreak()
                    .Build());

    /// <summary>
    /// This option configures local recovery for the state backend, which indicates whether to recovery from
    /// local snapshot. By default, local recovery is deactivated.
    ///
    /// <para>Local recovery currently only covers keyed state backends (including both the
    /// EmbeddedRocksDBStateBackend and the HashMapStateBackend).</para>
    /// </summary>
    public static readonly ConfigOption<bool> LocalRecovery =
        ConfigOptions.Key("execution.state-recovery.from-local")
            .BooleanType()
            .DefaultValue(false)
            .WithDeprecatedKeys("state.backend.local-recovery")
            .WithDescription(
                "This option configures local recovery for the state backend, which indicates whether to "
                    + "recovery from local snapshot. By default, local recovery is deactivated. Local "
                    + "recovery currently only covers keyed state backends (including both the "
                    + "EmbeddedRocksDBStateBackend and the HashMapStateBackend).");
}
