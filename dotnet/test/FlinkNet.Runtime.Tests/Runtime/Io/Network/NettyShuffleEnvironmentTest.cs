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

using FlinkNet.Configuration;
using FlinkNet.Metrics;
using FlinkNet.Runtime.ClusterFramework.Types;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.Io.Network;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.Shuffle;
using FlinkNet.Runtime.TaskManager;
using FlinkNet.Runtime.Throughput;
using FlinkNet.Tests.Runtime.Deployment;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Various tests for the <see cref="NettyShuffleEnvironment"/> class.</summary>
public class NettyShuffleEnvironmentTest
{
    private readonly ResourceID _location = ResourceID.Generate();

    private readonly Dictionary<string, IMetric> _metrics = [];

    /// <summary>Java's test blocks the release of the partition. Here, the executor doesn't get to
    /// it.</summary>
    [Fact]
    public async Task TestSlowIODoesNotBlockRelease()
    {
        var executor = new ConcurrentExclusiveSchedulerPair();
        using var releaseBlocker = new ManualResetEventSlim();
        Task blocker = Task.Factory.StartNew(
            releaseBlocker.Wait,
            CancellationToken.None,
            TaskCreationOptions.None,
            executor.ExclusiveScheduler);
        using NettyShuffleEnvironment shuffleEnvironment = new NettyShuffleEnvironmentBuilder
        {
            TaskManagerLocation = _location,
            IoExecutor = executor.ExclusiveScheduler,
        }.Build();
        ResultPartition partition = CreatePartition(shuffleEnvironment);
        partition.Setup();
        Assert.Equal([partition.PartitionId], shuffleEnvironment.GetPartitionsOccupyingLocalResources());

        shuffleEnvironment.ReleasePartitionsLocally([partition.PartitionId, new ResultPartitionID()]);
        Assert.False(partition.IsReleased);

        releaseBlocker.Set();
        await blocker.OrTimeout();
        executor.Complete();
        await executor.Completion.OrTimeout();
        Assert.True(partition.IsReleased);
        Assert.Empty(shuffleEnvironment.GetPartitionsOccupyingLocalResources());
    }

    [Fact]
    public void TestRegisteringDebloatingMetrics()
    {
        var config = new Configuration();
        config.Set(TaskManagerOptions.BufferDebloatEnabled, true);
        using NettyShuffleEnvironment shuffleEnvironment = new NettyShuffleEnvironmentBuilder
        {
            TaskManagerLocation = _location,
            DebloatConfiguration = BufferDebloatConfiguration.FromConfiguration(config),
        }.Build();

        CreateGates(shuffleEnvironment, 2);

        for (int i = 0; i < 2; i++)
        {
            Assert.Equal(
                TaskManagerOptions.StartingMemorySegmentSize.DefaultValue!.Bytes,
                GetGauge<int>($"Shuffle.Netty.Input.{i}.debloatedBufferSize"));
            Assert.Equal(0, GetGauge<long>($"Shuffle.Netty.Input.{i}.estimatedTimeToConsumeBuffersMs"));
        }

        // the metric of the task
        Assert.Equal(0, GetGauge<long>("estimatedTimeToConsumeBuffersMs"));
    }

    /// <summary>Not in Java: a task without inputs doesn't need any time to consume them.</summary>
    [Fact]
    public void TestDebloatingMetricWithoutGates()
    {
        var config = new Configuration();
        config.Set(TaskManagerOptions.BufferDebloatEnabled, true);
        using NettyShuffleEnvironment shuffleEnvironment = new NettyShuffleEnvironmentBuilder
        {
            DebloatConfiguration = BufferDebloatConfiguration.FromConfiguration(config),
        }.Build();

        CreateGates(shuffleEnvironment, 0);

        Assert.Equal(0, GetGauge<long>("estimatedTimeToConsumeBuffersMs"));
    }

    /// <summary>The metric group of this test doesn't accept a second metric with the same name.</summary>
    [Fact]
    public void TestInputChannelMetricsOnlyRegisterOnce()
    {
        using NettyShuffleEnvironment environment =
            new NettyShuffleEnvironmentBuilder { TaskManagerLocation = _location }.Build();

        CreateGates(environment, 3);

        Assert.Contains("numBytesInLocal", _metrics);
        Assert.Contains("Shuffle.Netty.Input.numBytesInLocal", _metrics);
    }

    /// <summary>Verifies that <see cref="RuntimeTask.SetupPartitionsAndGates"/> sets up (un)bounded buffer
    /// pool instances for various types of input and output channels working with the bare minimum of required
    /// buffers.</summary>
    /// <param name="bufferCount">outgoing: 1 buffer per channel + 1 extra buffer per partition; incoming: 1
    /// floating buffer per gate. PORT NOTE: Java's gates also need 2 exclusive buffers for each remote
    /// channel.</param>
    [Theory]
    [InlineData(2 + 1 + 2 + 1 + 2 + 1 + 4 + 1 + 4)]
    [InlineData(1000)]
    public void TestRegisterTaskWithLimitedBuffers(int bufferCount)
    {
        const int Channels = 2;
        const int Rp4Channels = 4;
        using NettyShuffleEnvironment network = new NettyShuffleEnvironmentBuilder
        {
            TaskManagerLocation = _location,
            NumNetworkBuffers = bufferCount,
        }.Build();
        int floatingBuffers = network.Configuration.FloatingNetworkBuffersPerGate;
        int exclusiveBuffers = network.Configuration.NetworkBuffersPerChannel;
        (IReadOnlyList<ResultPartition> partitions, IReadOnlyList<SingleInputGate> gates) =
            CreatePartitionsAndGates(network, Channels, Rp4Channels);

        RuntimeTask.SetupPartitionsAndGates(partitions, gates);

        // verify buffer pools for the result partitions
        Assert.Equal(
            [
                int.MaxValue,
                Channels * exclusiveBuffers + floatingBuffers,
                Channels * exclusiveBuffers + floatingBuffers,
                Rp4Channels * exclusiveBuffers + floatingBuffers,
            ],
            partitions.Select(partition => partition.BufferPool.MaxNumberOfMemorySegments));
        Assert.All(partitions, partition =>
        {
            int required = partition.NumberOfSubpartitions + 1;
            Assert.Equal(required, partition.BufferPool.NumberOfRequiredMemorySegments);
            Assert.True(partition.BufferPool.NumBuffers >= required);
            Assert.True(bufferCount == 1000 || partition.BufferPool.NumBuffers == required);
        });

        // verify buffer pools for the input gates
        Assert.All(gates, gate =>
        {
            Assert.Equal(1, gate.BufferPool.NumberOfRequiredMemorySegments);
            Assert.Equal(floatingBuffers, gate.BufferPool.MaxNumberOfMemorySegments);
        });
        Release(partitions, gates);
    }

    /// <summary>Verifies that <see cref="RuntimeTask.SetupPartitionsAndGates"/> fails if the bare minimum of
    /// required buffers is not available (we are one buffer short).</summary>
    [Fact]
    public void TestRegisterTaskWithInsufficientBuffers()
    {
        using NettyShuffleEnvironment network = new NettyShuffleEnvironmentBuilder
        {
            TaskManagerLocation = _location,
            NumNetworkBuffers = 2 + 1 + 2 + 1 + 2 + 1 + 4 + 1 + 4 - 1,
        }.Build();
        (IReadOnlyList<ResultPartition> partitions, IReadOnlyList<SingleInputGate> gates) =
            CreatePartitionsAndGates(network, 2, 4);

        IOException exception =
            Assert.Throws<IOException>(() => RuntimeTask.SetupPartitionsAndGates(partitions, gates));

        Assert.Contains("Insufficient number of network buffers", exception.Message);
        Release(partitions, gates);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestCreatedPartitionsAndGates()
    {
        using NettyShuffleEnvironment environment = new NettyShuffleEnvironmentBuilder
        {
            TaskManagerLocation = _location,
            NetworkBuffersPerChannel = 3,
            FloatingNetworkBuffersPerGate = 5,
            MaxBuffersPerChannel = 4,
            MaxOverdraftBuffersPerGate = 7,
            StartingBufferSize = 1000,
        }.Build();
        ShuffleIOOwnerContext context = CreateContext(environment);
        Assert.Equal("owner", context.OwnerName);
        ResultPartitionID[] partitionIds = [new(), new()];

        IReadOnlyList<ResultPartition> partitions = environment.CreateResultPartitionWriters(
            context,
            [
                DeploymentTestUtils.CreatePartitionDescriptor(
                    _location, 2, partitionIds[0], isNumberOfPartitionConsumerUndefined: true),
                DeploymentTestUtils.CreatePartitionDescriptor(
                    _location, 1, partitionIds[1], ResultPartitionType.Pipelined),
            ]);
        IReadOnlyList<SingleInputGate> gates = environment.CreateInputGates(
            context,
            [
                DeploymentTestUtils.CreateGateDescriptor(
                    _location, new IndexRange(1, 2), partitionIds, ResultPartitionType.Pipelined),
                DeploymentTestUtils.CreateGateDescriptor(_location, new IndexRange(0, 0), partitionIds[..1]),
            ]);

        Assert.Equal(partitionIds, partitions.Select(partition => partition.PartitionId));
        Assert.Equal([0, 1], partitions.Select(partition => partition.PartitionIndex));
        Assert.All(partitions, partition => Assert.Equal("owner", partition.OwningTaskName));
        Assert.Equal([2, 1], partitions.Select(partition => partition.NumberOfSubpartitions));
        Assert.Equal(
            [ResultPartitionType.PipelinedBounded, ResultPartitionType.Pipelined],
            partitions.Select(partition => partition.PartitionType));
        Assert.Equal(
            [true, false], partitions.Select(partition => partition.IsNumberOfPartitionConsumerUndefined));
        Assert.All(partitions, partition => Assert.Equal(128, partition.NumTargetKeyGroups));
        partitions[0].Setup();
        Assert.Equal(3, partitions[0].BufferPool.NumberOfRequiredMemorySegments);
        Assert.Equal(2 * 3 + 5, partitions[0].BufferPool.MaxNumberOfMemorySegments);
        Assert.Equal(7, partitions[0].BufferPool.MaxOverdraftBuffersPerGate);

        Assert.Equal([0, 1], gates.Select(gate => gate.GateIndex));
        Assert.All(gates, gate => Assert.Equal("owner", gate.OwningTaskName));
        Assert.Equal(
            [ResultPartitionType.Pipelined, ResultPartitionType.PipelinedBounded],
            gates.Select(gate => gate.ConsumedPartitionType));
        Assert.Equal(partitionIds, gates[0].InputChannels.Select(channel => channel.PartitionId));
        Assert.Equal([partitionIds[0]], gates[1].InputChannels.Select(channel => channel.PartitionId));
        var subpartitions = new ResultSubpartitionIndexSet(1, 2);
        Assert.All(
            gates[0].InputChannels,
            channel => Assert.Equal(subpartitions, channel.ConsumedSubpartitionIndexSet));
        gates[0].Setup();
        Assert.Equal(1, gates[0].BufferPool.NumberOfRequiredMemorySegments);
        Assert.Equal(5, gates[0].BufferPool.MaxNumberOfMemorySegments);

        // the metrics of single queues are only registered if they are asked for
        Assert.Contains("Shuffle.Netty.Output.Buffers.outputQueueLength", _metrics);
        Assert.DoesNotContain("Shuffle.Netty.Output.0.totalQueueLen", _metrics);
    }

    /// <summary>Not in Java: only connections within one process are possible so far.</summary>
    [Fact]
    public void TestPartitionOfOtherTaskManager()
    {
        using NettyShuffleEnvironment environment =
            new NettyShuffleEnvironmentBuilder { TaskManagerLocation = _location }.Build();
        Assert.Equal(-1, environment.Start());
        var partitionId = new ResultPartitionID();

        NotSupportedException exception = Assert.Throws<NotSupportedException>(
            () => environment.CreateInputGates(
                CreateContext(environment),
                [
                    DeploymentTestUtils.CreateGateDescriptor(
                        ResourceID.Generate(), new IndexRange(0, 0), [partitionId]),
                ]));

        Assert.Equal(
            $"The partition {partitionId} belongs to another TaskManager. The exchange of records between "
                + "machines is not supported yet.",
            exception.Message);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestUseAfterClose()
    {
        NettyShuffleEnvironment environment = new NettyShuffleEnvironmentBuilder
        {
            TaskManagerLocation = _location,
            NumNetworkBuffers = 100,
        }.Build();
        ResultPartition partition = CreatePartition(environment);
        partition.Setup();
        Assert.False(environment.IsClosed);

        environment.Dispose();

        Assert.True(environment.IsClosed);
        Assert.True(partition.IsReleased);
        Assert.True(partition.BufferPool.IsDestroyed);
        Assert.True(environment.NetworkBufferPool.IsDestroyed);
        environment.Dispose();
        ShuffleIOOwnerContext context = CreateContext(environment);
        AssertClosed(() => environment.CreateResultPartitionWriters(context, []));
        AssertClosed(() => environment.CreateInputGates(context, []));
        AssertClosed(() => environment.Start());

        static void AssertClosed(Action action) =>
            Assert.Equal(
                "The NettyShuffleEnvironment has already been shut down.",
                Assert.Throws<InvalidOperationException>(action).Message);
    }

    /// <summary>Not in Java: the metrics of the memory that all tasks share.</summary>
    [Fact]
    public void TestMetricsOfEnvironment()
    {
        using NettyShuffleEnvironment environment = new NettyShuffleEnvironmentBuilder
        {
            TaskManagerLocation = _location,
            NumNetworkBuffers = 100,
            BufferSize = 1024,
            MetricGroup = new RecordingMetricGroup(_metrics),
        }.Build();
        Assert.Equal(7, _metrics.Count);
        Check(used: 0, requested: 0);

        ResultPartition partition = CreatePartition(environment, new Dictionary<string, IMetric>());
        partition.Setup();
        partition.EmitRecord(new byte[3000], 0);

        // The pool of the partition has up to ten buffers. It always fetches the next one in advance.
        Check(used: 4, requested: 10);

        // This is called regularly by the metric reporters, to log a warning if there is not enough memory.
        Assert.IsAssignableFrom<IView>(_metrics["Shuffle.Netty.RequestedMemoryUsage"]).Update();

        void Check(int used, int requested)
        {
            Assert.Equal(100, GetGauge<int>("Shuffle.Netty.TotalMemorySegments"));
            Assert.Equal(100 * 1024, GetGauge<long>("Shuffle.Netty.TotalMemory"));
            Assert.Equal(100 - used, GetGauge<int>("Shuffle.Netty.AvailableMemorySegments"));
            Assert.Equal((100 - used) * 1024, GetGauge<long>("Shuffle.Netty.AvailableMemory"));
            Assert.Equal(used, GetGauge<int>("Shuffle.Netty.UsedMemorySegments"));
            Assert.Equal(used * 1024, GetGauge<long>("Shuffle.Netty.UsedMemory"));
            Assert.Equal(requested, GetGauge<int>("Shuffle.Netty.RequestedMemoryUsage"));
        }
    }

    /// <summary>Not in Java: the metrics of what a task sends.</summary>
    [Fact]
    public void TestOutputMetrics()
    {
        using NettyShuffleEnvironment environment = new NettyShuffleEnvironmentBuilder
        {
            TaskManagerLocation = _location,
            BufferSize = 1024,
            IsNetworkDetailedMetrics = true,
        }.Build();
        IReadOnlyList<ResultPartition> partitions = environment.CreateResultPartitionWriters(
            CreateContext(environment),
            [
                DeploymentTestUtils.CreatePartitionDescriptor(_location, 2),
                DeploymentTestUtils.CreatePartitionDescriptor(_location, 1),
            ]);
        Assert.Equal(3 + 2 * 4, _metrics.Count);

        // the partitions don't have a pool yet
        CheckTotals(length: 0, size: 0, usage: 0);
        CheckQueues(0, total: 0, min: 0, max: 0, average: 0);

        partitions[0].Setup();
        partitions[1].Setup();
        partitions[0].EmitRecord(new byte[3000], 0);
        partitions[0].EmitRecord(new byte[1000], 1);
        partitions[1].EmitRecord(new byte[10], 0);

        // 12 and 10 buffers
        CheckTotals(length: 5, size: 4000 + 10, usage: 5 / 22f);
        CheckQueues(0, total: 4, min: 1, max: 3, average: 2);
        CheckQueues(1, total: 1, min: 1, max: 1, average: 1);

        void CheckTotals(int length, long size, float usage)
        {
            Assert.Equal(length, GetGauge<int>("Shuffle.Netty.Output.Buffers.outputQueueLength"));
            Assert.Equal(size, GetGauge<long>("Shuffle.Netty.Output.Buffers.outputQueueSize"));
            Assert.Equal(usage, GetGauge<float>("Shuffle.Netty.Output.Buffers.outPoolUsage"));
        }

        void CheckQueues(int partition, long total, int min, int max, float average)
        {
            Assert.Equal(total, GetGauge<long>($"Shuffle.Netty.Output.{partition}.totalQueueLen"));
            Assert.Equal(min, GetGauge<int>($"Shuffle.Netty.Output.{partition}.minQueueLen"));
            Assert.Equal(max, GetGauge<int>($"Shuffle.Netty.Output.{partition}.maxQueueLen"));
            Assert.Equal(average, GetGauge<float>($"Shuffle.Netty.Output.{partition}.avgQueueLen"));
        }
    }

    /// <summary>Java's <c>InputBuffersMetricsTest</c> checks the same with channels to other machines, which
    /// have buffers of their own.</summary>
    [Fact]
    public void TestInputMetrics()
    {
        using NettyShuffleEnvironment environment = new NettyShuffleEnvironmentBuilder
        {
            TaskManagerLocation = _location,
            BufferSize = 1024,
        }.Build();
        ResultPartition partition = CreatePartition(environment, new Dictionary<string, IMetric>());
        partition.Setup();
        partition.EmitRecord(new byte[3000], 0);
        IReadOnlyList<SingleInputGate> gates = CreateGates(environment, 2, partition.PartitionId);

        // the gates don't have a pool yet
        Check(length: 0, usage: 0);
        Assert.Equal(8 + 8 + 5, _metrics.Count);

        gates[0].Setup();
        gates[1].Setup();
        Check(length: 0, usage: 0);
        LocalExchange.RequestPartitions(gates[0]);
        Check(length: 3, usage: 0);

        // both gates have eight floating buffers
        gates[0].BufferPool.RequestMemorySegment();
        gates[0].BufferPool.RequestMemorySegment();
        gates[1].BufferPool.RequestMemorySegment();
        Check(length: 3, usage: 3 / 16f);

        void Check(int length, float usage)
        {
            Assert.Equal(length, GetGauge<int>("Shuffle.Netty.Input.Buffers.inputQueueLength"));
            // as in Java, the size of what a local channel reads only counts for the partition
            Assert.Equal(0, GetGauge<long>("Shuffle.Netty.Input.Buffers.inputQueueSize"));
            Assert.Equal(usage, GetGauge<float>("Shuffle.Netty.Input.Buffers.inPoolUsage"));
            Assert.Equal(usage, GetGauge<float>("Shuffle.Netty.Input.Buffers.inputFloatingBuffersUsage"));
            Assert.Equal(0, GetGauge<float>("Shuffle.Netty.Input.Buffers.inputExclusiveBuffersUsage"));
        }
    }

    /// <summary>Not in Java: the metrics of a finished partition can be asked for until it is
    /// released.</summary>
    [Fact]
    public void TestMetricsOfPartition()
    {
        using NettyShuffleEnvironment environment =
            new NettyShuffleEnvironmentBuilder { TaskManagerLocation = _location }.Build();
        ResultPartition partition = CreatePartition(environment);
        partition.Setup();
        partition.EmitRecord(new byte[10], 0);

        IShuffleMetrics? metrics =
            environment.GetMetricsIfPartitionOccupyingLocalResource(partition.PartitionId);

        Assert.NotNull(metrics);
        Assert.Null(environment.GetMetricsIfPartitionOccupyingLocalResource(new ResultPartitionID()));
        partition.Release();
        environment.ResultPartitionManager.ReleasePartition(partition.PartitionId, null);
        Assert.Null(environment.GetMetricsIfPartitionOccupyingLocalResource(partition.PartitionId));
    }

    private T GetGauge<T>(string name) => ((IGauge<T>)_metrics[name]).GetValue();

    private ShuffleIOOwnerContext CreateContext(
        NettyShuffleEnvironment environment, IDictionary<string, IMetric>? metrics = null) =>
        environment.CreateShuffleIOOwnerContext(
            "owner", ExecutionAttemptID.RandomId(), new RecordingMetricGroup(metrics ?? _metrics));

    /// <summary>Creates four partitions, the last of which has more subpartitions, and four gates that read
    /// them. The last gate reads one subpartition of each of them.</summary>
    private (IReadOnlyList<ResultPartition> Partitions, IReadOnlyList<SingleInputGate> Gates)
        CreatePartitionsAndGates(NettyShuffleEnvironment environment, int channels, int rp4Channels)
    {
        ShuffleIOOwnerContext context = CreateContext(environment);
        ResultPartitionType[] types =
        [
            ResultPartitionType.Pipelined,
            ResultPartitionType.PipelinedBounded,
            ResultPartitionType.PipelinedBounded,
            ResultPartitionType.PipelinedBounded,
        ];
        IReadOnlyList<ResultPartition> partitions = environment.CreateResultPartitionWriters(
            context,
            [
                .. types.Select((type, i) => DeploymentTestUtils.CreatePartitionDescriptor(
                    _location, i == 3 ? rp4Channels : channels, type: type)),
            ]);
        ResultPartitionID[] partitionIds = [.. partitions.Select(partition => partition.PartitionId)];
        IReadOnlyList<SingleInputGate> gates = environment.CreateInputGates(
            context,
            [
                .. types.Select((type, i) => DeploymentTestUtils.CreateGateDescriptor(
                    _location,
                    new IndexRange(1, 1),
                    i == 3 ? partitionIds : [partitionIds[i], partitionIds[3]],
                    type)),
            ]);
        return (partitions, gates);
    }

    private static void Release(
        IReadOnlyList<ResultPartition> partitions, IReadOnlyList<SingleInputGate> gates)
    {
        foreach (ResultPartition partition in partitions)
        {
            partition.Release();
            partition.Dispose();
        }

        foreach (SingleInputGate gate in gates)
        {
            gate.Dispose();
        }
    }

    private ResultPartition CreatePartition(
        NettyShuffleEnvironment environment, IDictionary<string, IMetric>? metrics = null) =>
        Assert.Single(environment.CreateResultPartitionWriters(
            CreateContext(environment, metrics),
            [DeploymentTestUtils.CreatePartitionDescriptor(_location)]));

    private IReadOnlyList<SingleInputGate> CreateGates(
        NettyShuffleEnvironment environment, int numberOfGates, ResultPartitionID? partitionId = null) =>
        environment.CreateInputGates(
            CreateContext(environment),
            [
                .. Enumerable.Range(0, numberOfGates).Select(_ => DeploymentTestUtils.CreateGateDescriptor(
                    _location, new IndexRange(0, 0), [partitionId ?? new ResultPartitionID()])),
            ]);
}
