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
using FlinkNet.Metrics.Groups;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.ClusterFramework.Types;
using FlinkNet.Runtime.Deployment;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.Io.Network;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Metrics;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Shuffle;
using FlinkNet.Runtime.TaskManager;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Not in Java: tests of the <see cref="SingleInputGateFactory"/>.</summary>
public class SingleInputGateFactoryTest
{
    private readonly Dictionary<string, IMetric> _metrics = [];

    [Fact]
    public void TestCreate()
    {
        using var exchange = new LocalExchange();
        ResultPartitionID[] partitions = [new(), new(), new()];
        using SingleInputGate gate = exchange.CreateGate(new ResultSubpartitionIndexSet(2, 4), partitions);

        Assert.Equal("consumer", gate.OwningTaskName);
        Assert.Equal(ResultPartitionType.PipelinedBounded, gate.ConsumedPartitionType);
        Assert.NotNull(gate.ConsumedResultId);
        Assert.Equal(3, gate.NumberOfInputChannels);
        Assert.Equal(1, gate.BufferPool.NumberOfRequiredMemorySegments);
        Assert.Equal(8, gate.BufferPool.MaxNumberOfMemorySegments);
        for (int i = 0; i < partitions.Length; i++)
        {
            LocalRecoveredInputChannel channel =
                Assert.IsType<LocalRecoveredInputChannel>(gate.GetChannel(i));
            Assert.Equal(new InputChannelInfo(0, i), channel.ChannelInfo);
            Assert.Equal(partitions[i], channel.PartitionId);
            Assert.Equal(new ResultSubpartitionIndexSet(2, 4), channel.ConsumedSubpartitionIndexSet);
        }
    }

    /// <summary>The channels count what they receive.</summary>
    [Fact]
    public void TestMetrics()
    {
        using var exchange = new LocalExchange { TaskMetricGroup = new RecordingMetricGroup(_metrics) };
        ResultPartition partition = exchange.CreatePartition(1);
        SingleInputGate gate = exchange.CreateGate(new ResultSubpartitionIndexSet(0), partition.PartitionId);
        partition.EmitRecord(new byte[300], 0);
        partition.Finish();
        partition.Dispose();

        LocalExchange.RequestPartitions(gate);
        ReadAll(gate);

        // three buffers with data, and the end of the partition
        Assert.Equal(300 + 4, GetCount("numBytesInLocal"));
        Assert.Equal(4, GetCount("numBuffersInLocal"));
        Assert.Equal(0, GetCount("numBytesInRemote"));
        Assert.Equal(0, GetCount("numBuffersInRemote"));
        Assert.Equal(GetCount("numBytesInLocal"), GetCount("Shuffle.Netty.Input.numBytesInLocal"));
        exchange.AssertAllBuffersGivenBack();
    }

    /// <summary>If a gate would need more than the target time for the buffers in the queues, it asks for
    /// smaller ones.</summary>
    [Fact]
    public void TestBufferDebloating()
    {
        var configuration = new Configuration();
        configuration.Set(TaskManagerOptions.BufferDebloatEnabled, true);
        configuration.Set(TaskManagerOptions.StartingMemorySegmentSize, new MemorySize(1024));
        configuration.Set(TaskManagerOptions.MemorySegmentSize, new MemorySize(1024));
        configuration.Set(TaskManagerOptions.MinMemorySegmentSize, new MemorySize(100));
        configuration.Set(TaskManagerOptions.BufferDebloatSamples, 1);
        using var exchange = new LocalExchange(bufferSize: 1024)
        {
            TaskMetricGroup = new RecordingMetricGroup(_metrics),
            Configuration = configuration,
        };
        ResultPartition partition = exchange.CreatePartition(1);
        SingleInputGate gate = exchange.CreateGate(new ResultSubpartitionIndexSet(0), partition.PartitionId);
        Assert.Equal(1024, ((IGauge<int>)_metrics["Shuffle.Netty.Input.0.debloatedBufferSize"]).GetValue());
        LocalExchange.RequestPartitions(gate);

        // nothing received
        Thread.Sleep(2);
        gate.TriggerDebloating();
        Assert.Equal(100, ((IGauge<int>)_metrics["Shuffle.Netty.Input.0.debloatedBufferSize"]).GetValue());
        Assert.Equal(100_000, ((IGauge<long>)_metrics["Shuffle.Netty.Input.0.estimatedTimeToConsumeBuffersMs"]).GetValue());

        // The buffers have the announced size now, unless a record needs a larger one.
        for (int i = 0; i < 5; i++)
        {
            partition.EmitRecord(new byte[60], 0);
        }
        partition.EmitRecord(new byte[250], 0);
        partition.Finish();
        partition.Dispose();
        Assert.Equal([100, 100, 100, 250], ReadAll(gate));
        exchange.AssertAllBuffersGivenBack();
    }

    private long GetCount(string name) => ((ICounter)_metrics[name]).Count;

    /// <summary>Reads everything, and returns the sizes of the buffers with data.</summary>
    private static List<int> ReadAll(SingleInputGate gate)
    {
        var sizes = new List<int>();
        while (gate.GetNext() is { } next)
        {
            if (next.Buffer is { } buffer)
            {
                sizes.Add(buffer.Size);
                buffer.RecycleBuffer();
            }
        }
        gate.Dispose();
        return sizes;
    }
    /// <summary>A descriptor of another shuffle service.</summary>
    [Fact]
    public void TestUnknownDescriptor()
    {
        NettyShuffleEnvironmentConfiguration configuration =
            new NettyShuffleEnvironmentBuilder().BuildConfiguration();
        var factory = new SingleInputGateFactory(
            ResourceID.Generate(),
            configuration,
            new ResultPartitionManager(),
            new TaskEventDispatcher(),
            new NetworkBufferPool(10, 64));
        var metricGroup = new UnregisteredMetricsGroup();
        var descriptor = new InputGateDeploymentDescriptor(
            new IntermediateDataSetID(),
            ResultPartitionType.Pipelined,
            new IndexRange(0, 0),
            [new OtherShuffleDescriptor()]);

        ArgumentException exception = Assert.Throws<ArgumentException>(() => factory.Create(
            new ShuffleIOOwnerContext(
                "owner", ExecutionAttemptID.RandomId(), metricGroup, metricGroup, metricGroup),
            0,
            descriptor,
            new InputChannelMetrics(metricGroup)));

        Assert.Equal(
            $"Unsupported ShuffleDescriptor type <{typeof(OtherShuffleDescriptor)}>, only "
                + "<FlinkNet.Runtime.Shuffle.NettyShuffleDescriptor> is supported",
            exception.Message);
    }

    private sealed class OtherShuffleDescriptor : IShuffleDescriptor
    {
        public ResultPartitionID ResultPartitionID { get; } = new();

        public ResourceID? StoresLocalResourcesOn => null;
    }
}
