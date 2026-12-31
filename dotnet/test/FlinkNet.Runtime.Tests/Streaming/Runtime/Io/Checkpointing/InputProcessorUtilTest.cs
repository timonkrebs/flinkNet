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
using FlinkNet.Metrics;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api.Graph;
using FlinkNet.Streaming.Runtime.Io.Checkpointing;
using FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Tests.Runtime.Metrics.Util;
using FlinkNet.Tests.Streaming.Runtime.Tasks;
using FlinkNet.Tests.TestUtils;
using Xunit;
using CheckpointType = FlinkNet.Runtime.Checkpoint.CheckpointType;

namespace FlinkNet.Tests.Streaming.Runtime.Io.Checkpointing;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Tests for the behaviors of the <see cref="InputProcessorUtil"/>.</summary>
public class InputProcessorUtilTest
{
    // First input gate has index larger than the second
    private readonly IReadOnlyList<IndexedInputGate>[] _inputGates = [[CreateGate(1, 4)], [CreateGate(0, 2)]];

    [Fact]
    public void TestCreateCheckpointedMultipleInputGate()
    {
        Configuration jobConfiguration = CreateConfiguration(CheckpointingMode.ExactlyOnce, unaligned: true);
        var target = new ValidatingCheckpointHandler();
        using CheckpointBarrierHandler barrierHandler = CreateHandler(jobConfiguration, target);
        CheckpointedInputGate[] checkpointedInputGates =
            InputProcessorUtil.CreateCheckpointedMultipleInputGate(
                new SyncMailboxExecutor(),
                _inputGates,
                UnregisteredMetricGroups.CreateUnregisteredTaskMetricGroup().IOMetricGroup,
                barrierHandler,
                new StreamConfig(new Configuration()));
        Assert.Equal([4, 2], checkpointedInputGates.Select(gate => gate.NumberOfInputChannels));

        ProcessBarrierOnAllChannels(barrierHandler);
        Assert.True(barrierHandler.GetAllBarriersReceivedFuture(1).IsCompletedSuccessfully);

        // Not in Java.
        Assert.Equal([1L], target.TriggeredCheckpoints);
        Assert.True(target.TriggeredCheckpointOptions[0].IsUnalignedCheckpoint);
    }

    // Not in Java.
    [Theory]
    [InlineData(CheckpointingMode.ExactlyOnce, false, typeof(SingleCheckpointBarrierHandler))]
    [InlineData(CheckpointingMode.ExactlyOnce, true, typeof(SingleCheckpointBarrierHandler))]
    [InlineData(CheckpointingMode.AtLeastOnce, false, typeof(CheckpointBarrierTracker))]
    public void TestCreateCheckpointBarrierHandler(CheckpointingMode mode, bool unaligned, Type expectedType)
    {
        using CheckpointBarrierHandler barrierHandler =
            CreateHandler(CreateConfiguration(mode, unaligned), new ValidatingCheckpointHandler());
        Assert.IsType(expectedType, barrierHandler);

        // It blocks a channel with a barrier only if the barriers have to be aligned.
        var channelInfo = new InputChannelInfo(1, 0);
        barrierHandler.ProcessBarrier(
            new CheckpointBarrier(1, 42, CheckpointOptions.ForCheckpointWithDefaultLocation()),
            channelInfo,
            isRpcTriggered: false);
        Assert.True(barrierHandler.IsCheckpointPending);
    }

    // Not in Java.
    [Fact]
    public void TestRegistersMetricsOfAlignment()
    {
        var metrics = new Dictionary<string, IMetric>();
        var registry = new TestingMetricRegistry
        {
            RegisterConsumer = (metric, name, _) => metrics[name] = metric,
        };
        TaskMetricGroup metricGroup = new TaskManagerJobMetricGroup(
                registry,
                UnregisteredMetricGroups.CreateUnregisteredTaskManagerMetricGroup(),
                new JobID(),
                "job")
            .AddTask(ExecutionAttemptID.RandomId(), "task")!;
        using CheckpointBarrierHandler barrierHandler = CreateHandler(
            CreateConfiguration(CheckpointingMode.ExactlyOnce, unaligned: false),
            new ValidatingCheckpointHandler());
        InputProcessorUtil.CreateCheckpointedMultipleInputGate(
            new SyncMailboxExecutor(),
            _inputGates,
            metricGroup.IOMetricGroup,
            barrierHandler,
            new StreamConfig(new Configuration()));

        Assert.Equal(0L, GetValue(MetricNames.CheckpointAlignmentTime));
        Assert.Equal(0L, GetValue(MetricNames.CheckpointStartDelayTime));

        barrierHandler.ProcessBarrier(
            new CheckpointBarrier(1, 42, CheckpointOptions.ForCheckpointWithDefaultLocation()),
            new InputChannelInfo(1, 0),
            isRpcTriggered: false);
        Assert.True(GetValue(MetricNames.CheckpointAlignmentTime) > 0);
        Assert.True(GetValue(MetricNames.CheckpointStartDelayTime) > 0);

        long GetValue(string name) => Assert.IsAssignableFrom<IGauge<long>>(metrics[name]).GetValue();
    }

    private CheckpointBarrierHandler CreateHandler(
        Configuration jobConfiguration, ValidatingCheckpointHandler target) =>
        InputProcessorUtil.CreateCheckpointBarrierHandler(
            target,
            jobConfiguration,
            new StreamConfig(new Configuration()),
            new TestSubtaskCheckpointCoordinator(IChannelStateWriter.NoOp),
            "test",
            _inputGates,
            new SyncMailboxExecutor(),
            new TestProcessingTimeService());

    private static Configuration CreateConfiguration(CheckpointingMode mode, bool unaligned)
    {
        var configuration = new Configuration();
        configuration.Set(CheckpointingOptions.CheckpointingInterval, TimeSpan.FromSeconds(1));
        configuration.Set(CheckpointingOptions.CheckpointingConsistencyMode, mode);
        configuration.Set(CheckpointingOptions.EnableUnaligned, unaligned);
        return configuration;
    }

    private void ProcessBarrierOnAllChannels(CheckpointBarrierHandler barrierHandler)
    {
        foreach (IndexedInputGate inputGate in _inputGates.SelectMany(gates => gates))
        {
            for (int channelId = 0; channelId < inputGate.NumberOfInputChannels; channelId++)
            {
                barrierHandler.ProcessBarrier(
                    new CheckpointBarrier(
                        1,
                        42,
                        CheckpointOptions.Unaligned(
                            CheckpointType.Checkpoint, CheckpointStorageLocationReference.Default)),
                    new InputChannelInfo(inputGate.InputGateIndex, channelId),
                    isRpcTriggered: false);
            }
        }
    }

    private static SingleInputGate CreateGate(int index, int numChannels)
    {
        SingleInputGate gate =
            new SingleInputGateBuilder { NumberOfChannels = numChannels, GateIndex = index }.Build();
        TestInputChannel.CreateInputChannels(gate, numChannels);
        return gate;
    }
}
