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

using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Throughput;
using FlinkNet.Tests.Runtime.Io.Network.Buffers;
using FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Util.Clocks;
using FlinkNet.Util.Concurrent;
using Xunit;
using static FlinkNet.Tests.Runtime.Io.Network.Buffers.BufferBuilderTestUtils;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition;

/// <summary>Tests verifying fairness in input gates.</summary>
public class InputGateFairnessTest
{
    private const int NumberOfChannels = 37;

    private const int BuffersPerChannel = 27;

    private readonly PipelinedResultPartition[] _resultPartitions =
        [.. Enumerable.Range(0, NumberOfChannels).Select(_ => new ResultPartitionBuilder().Build())];

    private ResultSubpartition[] Sources =>
        [.. _resultPartitions.Select(resultPartition => resultPartition.AllPartitions[0])];

    [Fact]
    public void TestFairConsumptionLocalChannelsPreFilled()
    {
        using BufferConsumer bufferConsumer = CreateFilledFinishedBufferConsumer(42);

        // ----- create some source channels and fill them with buffers -----
        foreach (ResultSubpartition subpartition in Sources)
        {
            for (int p = 0; p < BuffersPerChannel; p++)
            {
                subpartition.Add(bufferConsumer.Copy());
            }
            subpartition.Finish();
        }

        // ----- create reading side -----
        SingleInputGate gate = CreateGate();

        // read all the buffers and the EOF event
        for (int i = NumberOfChannels * (BuffersPerChannel + 1); i > 0; --i)
        {
            Assert.NotNull(gate.GetNext());
            AssertFair();
        }

        Assert.Null(gate.GetNext());
    }

    [Fact]
    public void TestFairConsumptionLocalChannels()
    {
        using BufferConsumer bufferConsumer = CreateFilledFinishedBufferConsumer(42);

        // seed one initial buffer
        Sources[12].Add(bufferConsumer.Copy());

        // ----- create reading side -----
        SingleInputGate gate = CreateGate();

        // read all the buffers and the EOF event
        for (int i = 0; i < NumberOfChannels * BuffersPerChannel; i++)
        {
            Assert.NotNull(gate.GetNext());
            AssertFair();

            if (i % (2 * NumberOfChannels) == 0)
            {
                // add three buffers to each channel, in random order
                int[] order =
                    [.. Enumerable.Range(0, 3 * NumberOfChannels).Select(n => n % NumberOfChannels)];
                new Random(i).Shuffle(order);
                foreach (int index in order)
                {
                    Sources[index].Add(bufferConsumer.Copy());
                }
            }
        }
        // there is still more in the queues
    }

    // ------------------------------------------------------------------------
    //  Utilities
    // ------------------------------------------------------------------------

    /// <summary>The queues of all channels have the same length, up to one buffer.</summary>
    private void AssertFair()
    {
        int[] sizes = [.. Sources.Select(source => source.GetNumberOfQueuedBuffers())];
        Assert.InRange(sizes.Max() - sizes.Min(), 0, 1);
    }

    private FairnessVerifyingInputGate CreateGate()
    {
        var gate = new FairnessVerifyingInputGate(NumberOfChannels);
        foreach (PipelinedResultPartition partition in _resultPartitions)
        {
            partition.Setup();
        }
        InputChannelTestUtils.SetupInputGate(
            gate,
            [
                .. _resultPartitions.Select((partition, i) => new InputChannelBuilder
                {
                    ChannelIndex = i,
                    PartitionManager = partition.PartitionManager,
                    PartitionId = partition.PartitionId,
                }.BuildLocalChannel(gate)),
            ]);
        return gate;
    }

    private sealed class FairnessVerifyingInputGate(int numberOfInputChannels)
        : SingleInputGate(
            "Test Task Name",
            gateIndex: 0,
            new IntermediateDataSetID(),
            ResultPartitionType.Pipelined,
            numberOfInputChannels,
            () => new NoOpBufferPool(),
            new NetworkBufferPool(1, 1),
            new ThroughputCalculator(SystemClock.Instance),
            bufferDebloater: null)
    {
        public override BufferOrEvent? GetNext()
        {
            using (Synchronized.On(InputChannelsWithData))
            {
                Assert.InRange(InputChannelsWithData.Count, 0, NumberOfInputChannels);
                Assert.Equal(InputChannelsWithData.Count, InputChannelsWithData.Distinct().Count());
            }

            return base.GetNext();
        }
    }
}
