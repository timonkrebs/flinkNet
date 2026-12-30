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

using FlinkNet.Metrics;
using FlinkNet.Metrics.Groups;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Io.Network;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Metrics;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Throughput;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>What the tasks of one process need to exchange records. The <c>NettyShuffleEnvironment</c>, which
/// will have this role, isn't ported yet.</summary>
public sealed class LocalExchange(int numberOfBuffers = 1024, int bufferSize = 128) : IDisposable
{
    public int NetworkBuffersPerChannel { get; init; } = 2;

    public int FloatingNetworkBuffersPerGate { get; init; } = 8;

    public int MaxOverdraftBuffersPerGate { get; init; } = 5;

    public int MaxBuffersPerChannel { get; init; } = int.MaxValue;

    public IMetricGroup InputMetricGroup { get; init; } = new UnregisteredMetricsGroup();

    /// <summary>The settings of the buffer debloating.</summary>
    public Configuration Configuration { get; init; } = new();

    public NetworkBufferPool NetworkBufferPool { get; } = new(numberOfBuffers, bufferSize);

    public ResultPartitionManager PartitionManager { get; } = new();

    public TaskEventDispatcher TaskEventDispatcher { get; } = new();

    /// <summary>Creates a partition of the first task, and sets it up.</summary>
    public ResultPartition CreatePartition(
        int numberOfSubpartitions, ResultPartitionType type = ResultPartitionType.PipelinedBounded)
    {
        ResultPartition partition = new ResultPartitionFactory(
            PartitionManager,
            NetworkBufferPool,
            NetworkBuffersPerChannel,
            FloatingNetworkBuffersPerGate,
            startingBufferSize: int.MaxValue,
            MaxBuffersPerChannel,
            MaxOverdraftBuffersPerGate).Create(
                "producer", 0, new ResultPartitionID(), type, numberOfSubpartitions, numberOfSubpartitions);
        partition.Setup();
        TaskEventDispatcher.RegisterPartition(partition.PartitionId);
        return partition;
    }

    /// <summary>Creates a gate of the second task, and sets it up.</summary>
    /// <param name="subpartitions">The subpartitions that the gate reads from each partition.</param>
    /// <param name="partitions">The partitions that the gate reads, with one channel for each of
    /// them.</param>
    public SingleInputGate CreateGate(
        ResultSubpartitionIndexSet subpartitions, params ResultPartitionID[] partitions)
    {
        SingleInputGate gate = new SingleInputGateFactory(
            PartitionManager,
            TaskEventDispatcher,
            NetworkBufferPool,
            partitionRequestInitialBackoff: 1,
            partitionRequestMaxBackoff: 1_000,
            maxRequiredBuffersPerGate: null,
            NetworkBuffersPerChannel,
            FloatingNetworkBuffersPerGate,
            BufferDebloatConfiguration.FromConfiguration(Configuration)).Create(
                "consumer",
                InputMetricGroup,
                gateIndex: 0,
                new IntermediateDataSetID(),
                ResultPartitionType.PipelinedBounded,
                [.. partitions.Select(partition => (partition, subpartitions))],
                new InputChannelMetrics(InputMetricGroup));
        gate.Setup();
        return gate;
    }

    /// <summary>Does what a task does with its gates before it reads them.</summary>
    public static void RequestPartitions(InputGate gate)
    {
        gate.FinishReadRecoveredState();
        while (!gate.GetStateConsumedFuture().IsCompleted)
        {
            Assert.Null(gate.PollNext());
        }
        gate.SetChannelStateWriter(IChannelStateWriter.NoOp);
        gate.RequestPartitions();
    }

    public void AssertAllBuffersGivenBack() =>
        Assert.Equal(numberOfBuffers, NetworkBufferPool.NumberOfAvailableMemorySegments);

    public void Dispose()
    {
        NetworkBufferPool.DestroyAllBufferPools();
        NetworkBufferPool.Destroy();
    }
}
