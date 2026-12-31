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
using FlinkNet.Runtime.ClusterFramework.Types;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.Io.Network;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.Shuffle;
using FlinkNet.Runtime.Throughput;
using FlinkNet.Tests.Runtime.Deployment;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>The <see cref="NettyShuffleEnvironment"/> of one process, in which tests create partitions and
/// gates that read them.</summary>
public sealed class LocalExchange(int numberOfBuffers = 1024, int bufferSize = 128) : IDisposable
{
    private NettyShuffleEnvironment? _environment;

    /// <summary>The TaskManager in which all partitions and gates are.</summary>
    public ResourceID Location { get; } = ResourceID.Generate();

    public int NetworkBuffersPerChannel { get; init; } = 2;

    public int FloatingNetworkBuffersPerGate { get; init; } = 8;

    public int MaxOverdraftBuffersPerGate { get; init; } = 5;

    public int MaxBuffersPerChannel { get; init; } = int.MaxValue;

    public bool IsNetworkDetailedMetrics { get; init; }

    /// <summary>The group for the metrics of the tasks that own the partitions and gates.</summary>
    public IMetricGroup TaskMetricGroup { get; init; } = new UnregisteredMetricsGroup();

    /// <summary>The settings of the buffer debloating.</summary>
    public Configuration Configuration { get; init; } = new();

    public TaskEventDispatcher TaskEventDispatcher { get; } = new();

    public NettyShuffleEnvironment Environment => _environment ??= new NettyShuffleEnvironmentBuilder
    {
        TaskManagerLocation = Location,
        NumNetworkBuffers = numberOfBuffers,
        BufferSize = bufferSize,
        PartitionRequestInitialBackoff = 1,
        PartitionRequestMaxBackoff = 10_000,
        NetworkBuffersPerChannel = NetworkBuffersPerChannel,
        FloatingNetworkBuffersPerGate = FloatingNetworkBuffersPerGate,
        MaxRequiredBuffersPerGate = null,
        MaxBuffersPerChannel = MaxBuffersPerChannel,
        MaxOverdraftBuffersPerGate = MaxOverdraftBuffersPerGate,
        IsNetworkDetailedMetrics = IsNetworkDetailedMetrics,
        DebloatConfiguration = BufferDebloatConfiguration.FromConfiguration(Configuration),
        TaskEventPublisher = TaskEventDispatcher,
    }.Build();

    public NetworkBufferPool NetworkBufferPool => Environment.NetworkBufferPool;

    /// <summary>Creates a partition of the first task, and sets it up.</summary>
    public ResultPartition CreatePartition(
        int numberOfSubpartitions, ResultPartitionType type = ResultPartitionType.PipelinedBounded)
    {
        ResultPartition partition = Assert.Single(Environment.CreateResultPartitionWriters(
            CreateOwnerContext("producer"),
            [DeploymentTestUtils.CreatePartitionDescriptor(Location, numberOfSubpartitions, type: type)]));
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
        SingleInputGate gate = Assert.Single(Environment.CreateInputGates(
            CreateOwnerContext("consumer"),
            [DeploymentTestUtils.CreateGateDescriptor(Location, subpartitions, partitions)]));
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

    public bool AreAllBuffersGivenBack =>
        NetworkBufferPool.NumberOfAvailableMemorySegments == numberOfBuffers;

    public void AssertAllBuffersGivenBack() =>
        Assert.Equal(numberOfBuffers, NetworkBufferPool.NumberOfAvailableMemorySegments);

    public void Dispose() => _environment?.Dispose();

    private ShuffleIOOwnerContext CreateOwnerContext(string name) =>
        Environment.CreateShuffleIOOwnerContext(name, ExecutionAttemptID.RandomId(), TaskMetricGroup);
}
