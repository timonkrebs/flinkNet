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

using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Metrics;

namespace FlinkNet.Runtime.Io.Network.Partition.Consumer;

/// <summary>An input channel reads recovered state from previous unaligned checkpoint snapshots and then
/// converts into <see cref="LocalInputChannel"/> finally.</summary>
public class LocalRecoveredInputChannel : RecoveredInputChannel
{
    private readonly IResultPartitionProvider _partitionManager;

    private readonly ITaskEventPublisher _taskEventPublisher;

    internal LocalRecoveredInputChannel(
        SingleInputGate inputGate,
        int channelIndex,
        ResultPartitionID partitionId,
        ResultSubpartitionIndexSet consumedSubpartitionIndexSet,
        IResultPartitionProvider partitionManager,
        ITaskEventPublisher taskEventPublisher,
        int initialBackoff,
        int maxBackoff,
        int networkBuffersPerChannel,
        InputChannelMetrics metrics)
        : base(
            inputGate,
            channelIndex,
            partitionId,
            consumedSubpartitionIndexSet,
            initialBackoff,
            maxBackoff,
            metrics.NumBytesInLocalCounter,
            metrics.NumBuffersInLocalCounter,
            networkBuffersPerChannel)
    {
        ArgumentNullException.ThrowIfNull(partitionManager);
        ArgumentNullException.ThrowIfNull(taskEventPublisher);
        _partitionManager = partitionManager;
        _taskEventPublisher = taskEventPublisher;
    }

    protected override InputChannel ToInputChannelInternal(IReadOnlyList<IBuffer> remainingBuffers) =>
        new LocalInputChannel(
            InputGate,
            ChannelIndex,
            PartitionId,
            ConsumedSubpartitionIndexSet,
            _partitionManager,
            _taskEventPublisher,
            InitialBackoff,
            MaxBackoff,
            NumBytesIn,
            NumBuffersIn,
            ChannelStateWriter,
            remainingBuffers);
}
