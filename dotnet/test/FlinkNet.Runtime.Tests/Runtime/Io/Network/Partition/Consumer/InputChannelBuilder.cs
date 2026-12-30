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

using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Io.Network;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Metrics;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;

/// <summary>Builder for various <see cref="InputChannel"/> types.</summary>
public sealed class InputChannelBuilder
{
    public int ChannelIndex { get; init; }

    public ResultPartitionID PartitionId { get; init; } = new();

    public ResultSubpartitionIndexSet SubpartitionIndexSet { get; init; } = new(0);

    public IResultPartitionProvider PartitionManager { get; init; } =
        new TestingResultPartitionManager(new NoOpResultSubpartitionView());

    public ITaskEventPublisher TaskEventPublisher { get; init; } = new TaskEventDispatcher();

    public IChannelStateWriter StateWriter { get; init; } = IChannelStateWriter.NoOp;

    public int InitialBackoff { get; init; }

    public int MaxBackoff { get; init; }

    public int NetworkBuffersPerChannel { get; init; } = 2;

    /// <summary>The buffers that a local channel takes over from a recovered one.</summary>
    public IReadOnlyList<IBuffer> RecoveredBuffers { get; init; } = [];

    public InputChannelMetrics Metrics { get; init; } = InputChannelTestUtils.CreateUnregisteredMetrics();

    public LocalInputChannel BuildLocalChannel(SingleInputGate inputGate) =>
        new(
            inputGate,
            ChannelIndex,
            PartitionId,
            SubpartitionIndexSet,
            PartitionManager,
            TaskEventPublisher,
            InitialBackoff,
            MaxBackoff,
            Metrics.NumBytesInLocalCounter,
            Metrics.NumBuffersInLocalCounter,
            StateWriter,
            RecoveredBuffers);

    public LocalRecoveredInputChannel BuildLocalRecoveredChannel(SingleInputGate inputGate)
    {
        var channel = new LocalRecoveredInputChannel(
            inputGate,
            ChannelIndex,
            PartitionId,
            SubpartitionIndexSet,
            PartitionManager,
            TaskEventPublisher,
            InitialBackoff,
            MaxBackoff,
            NetworkBuffersPerChannel,
            Metrics);
        channel.SetChannelStateWriter(StateWriter);
        return channel;
    }
}
