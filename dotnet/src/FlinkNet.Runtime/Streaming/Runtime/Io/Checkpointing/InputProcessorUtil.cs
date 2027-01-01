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
using FlinkNet.Api.Common.Operators;
using FlinkNet.Configuration;
using FlinkNet.Core.Execution;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.JobGraphs.Tasks;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Streaming.Api.Graph;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Util.Clocks;

namespace FlinkNet.Streaming.Runtime.Io.Checkpointing;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>
/// Utility for creating <see cref="CheckpointedInputGate"/> based on checkpoint mode for
/// <see cref="StreamOneInputProcessor{TIn}"/>.
///
/// <para>PORT NOTE: sources can't be chained to the inputs of another operator yet, so the only inputs are
/// those from the network.</para>
/// </summary>
[Internal]
public static class InputProcessorUtil
{
    /// <summary>Creates one gate for each input of a task.</summary>
    /// <param name="mailboxExecutor">Processes the events that overtake the data.</param>
    /// <param name="inputGates">The gates of each input.</param>
    /// <param name="taskIOMetricGroup">Gets the metrics of the alignment.</param>
    /// <param name="barrierHandler">Handles the barriers of all inputs.</param>
    /// <param name="config">The configuration of the task.</param>
    public static CheckpointedInputGate[] CreateCheckpointedMultipleInputGate(
        IMailboxExecutor mailboxExecutor,
        IReadOnlyList<IndexedInputGate>[] inputGates,
        TaskIOMetricGroup taskIOMetricGroup,
        CheckpointBarrierHandler barrierHandler,
        StreamConfig config)
    {
        RegisterCheckpointMetrics(taskIOMetricGroup, barrierHandler);

        return
        [
            .. inputGates.Select(InputGateUtil.CreateInputGate)
                .Select(unionedInputGate => new CheckpointedInputGate(
                    unionedInputGate,
                    barrierHandler,
                    mailboxExecutor,
                    config.IsGraphContainingLoops
                        ? IUpstreamRecoveryTracker.NoOp
                        : IUpstreamRecoveryTracker.ForInputGate(unionedInputGate))),
        ];
    }

    public static CheckpointBarrierHandler CreateCheckpointBarrierHandler(
        ICheckpointableTask toNotifyOnCheckpoint,
        Configuration jobConfiguration,
        StreamConfig config,
        ISubtaskCheckpointCoordinator checkpointCoordinator,
        string taskName,
        IReadOnlyList<IndexedInputGate>[] inputGates,
        IMailboxExecutor mailboxExecutor,
        ITimerService timerService)
    {
        ICheckpointableInput[] inputs =
        [
            .. inputGates.SelectMany(gates => gates).OrderBy(gate => gate.InputGateIndex),
        ];
        int numberOfChannels = inputs.Sum(input => input.NumberOfInputChannels);
        Clock clock = SystemClock.Instance;
        bool enableCheckpointAfterTasksFinished =
            config.Configuration.Get(CheckpointingOptions.EnableCheckpointsAfterTasksFinish);
        bool isUnalignedCheckpointEnabled =
            CheckpointingOptions.IsUnalignedCheckpointEnabled(jobConfiguration);

        CheckpointingMode checkpointingMode = CheckpointingOptions.GetCheckpointingMode(jobConfiguration);
        switch (checkpointingMode)
        {
            case CheckpointingMode.ExactlyOnce when isUnalignedCheckpointEnabled:
                return SingleCheckpointBarrierHandler.Alternating(
                    taskName,
                    toNotifyOnCheckpoint,
                    checkpointCoordinator,
                    clock,
                    numberOfChannels,
                    BarrierAlignmentUtil.CreateRegisterTimerCallback(mailboxExecutor, timerService),
                    enableCheckpointAfterTasksFinished,
                    inputs);
            case CheckpointingMode.ExactlyOnce:
                return SingleCheckpointBarrierHandler.Aligned(
                    taskName,
                    toNotifyOnCheckpoint,
                    clock,
                    numberOfChannels,
                    BarrierAlignmentUtil.CreateRegisterTimerCallback(mailboxExecutor, timerService),
                    enableCheckpointAfterTasksFinished,
                    inputs);
            case CheckpointingMode.AtLeastOnce when isUnalignedCheckpointEnabled:
                throw new InvalidOperationException(
                    "Cannot use unaligned checkpoints with AT_LEAST_ONCE checkpointing mode");
            case CheckpointingMode.AtLeastOnce:
                return new CheckpointBarrierTracker(
                    numberOfChannels, toNotifyOnCheckpoint, clock, enableCheckpointAfterTasksFinished);
            default:
                throw new NotSupportedException("Unrecognized Checkpointing Mode: " + checkpointingMode);
        }
    }

    private static void RegisterCheckpointMetrics(
        TaskIOMetricGroup taskIOMetricGroup, CheckpointBarrierHandler barrierHandler)
    {
        taskIOMetricGroup.Gauge(
            MetricNames.CheckpointAlignmentTime,
            new FuncGauge<long>(barrierHandler.GetAlignmentDurationNanos));
        taskIOMetricGroup.Gauge(
            MetricNames.CheckpointStartDelayTime,
            new FuncGauge<long>(() => barrierHandler.CheckpointStartDelayNanos));
    }
}
