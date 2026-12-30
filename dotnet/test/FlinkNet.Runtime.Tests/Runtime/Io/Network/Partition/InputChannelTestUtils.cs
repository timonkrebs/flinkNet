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

using FlinkNet.Metrics.Groups;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Metrics;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Tests.Runtime.Io.Network.Buffers;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition;

/// <summary>Some utility methods used for testing <see cref="InputChannel"/>s and
/// <see cref="InputGate"/>s.</summary>
public static class InputChannelTestUtils
{
    public static InputChannelMetrics CreateUnregisteredMetrics() => new(new UnregisteredMetricsGroup());

    /// <summary>Creates a view that has a buffer, or none.</summary>
    public static IResultSubpartitionView CreateResultSubpartitionView(bool addBuffer) =>
        addBuffer
            ? CreateResultSubpartitionView(BufferBuilderTestUtils.CreateFilledFinishedBufferConsumer(4096))
            : CreateResultSubpartitionView();

    public static IResultSubpartitionView CreateResultSubpartitionView(params BufferConsumer[] buffers)
    {
        PipelinedResultPartition parent = PartitionTestUtils.CreatePartition(ResultPartitionType.Pipelined);
        parent.SetChannelStateWriter(IChannelStateWriter.NoOp);
        ResultSubpartition subpartition = parent.AllPartitions[0];
        foreach (BufferConsumer buffer in buffers)
        {
            subpartition.Add(buffer);
        }
        return subpartition.CreateReadView(new NoOpBufferAvailabilityListener());
    }

    /// <summary>Sets the channels of a gate, and requests their partitions.</summary>
    public static void SetupInputGate(SingleInputGate gate, params InputChannel[] channels)
    {
        gate.SetInputChannels(channels);
        gate.Setup();
        gate.RequestPartitions();
    }
}
