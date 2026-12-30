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

using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using Xunit;
using static FlinkNet.Runtime.Io.Network.Partition.Consumer.InputGateSpecUtils;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;

/// <summary>Tests for <see cref="GateBuffersSpec"/>.</summary>
public class GateBuffersSpecTest
{
    public static TheoryData<ResultPartitionType> Parameters() => new(Enum.GetValues<ResultPartitionType>());

    [Theory]
    [MemberData(nameof(Parameters))]
    public void TestCalculationWithSufficientRequiredBuffers(ResultPartitionType partitionType) =>
        CheckBuffersInGate(
            CreateGateBuffersSpec(499, partitionType),
            minFloating: 1,
            maxFloating: 8,
            numExclusivePerChannel: 2,
            targetTotalBuffersPerGate: 1006);

    [Theory]
    [MemberData(nameof(Parameters))]
    public void TestCalculationWithOneExclusiveBuffer(ResultPartitionType partitionType)
    {
        bool isPipeline = IsPipelinedOrHybridResultPartition(partitionType);
        CheckBuffersInGate(
            CreateGateBuffersSpec(500, partitionType),
            minFloating: isPipeline ? 1 : 500,
            maxFloating: isPipeline ? 8 : 508,
            numExclusivePerChannel: isPipeline ? 2 : 1,
            targetTotalBuffersPerGate: 1008);
    }

    [Theory]
    [MemberData(nameof(Parameters))]
    public void TestUpperBoundaryCalculationWithOneExclusiveBuffer(ResultPartitionType partitionType)
    {
        bool isPipeline = IsPipelinedOrHybridResultPartition(partitionType);
        CheckBuffersInGate(
            CreateGateBuffersSpec(999, partitionType),
            minFloating: 1,
            maxFloating: isPipeline ? 8 : 1007,
            numExclusivePerChannel: isPipeline ? 2 : 1,
            targetTotalBuffersPerGate: 2006);
    }

    [Theory]
    [MemberData(nameof(Parameters))]
    public void TestBoundaryCalculationWithoutExclusiveBuffer(ResultPartitionType partitionType)
    {
        bool isPipeline = IsPipelinedOrHybridResultPartition(partitionType);
        CheckBuffersInGate(
            CreateGateBuffersSpec(1000, partitionType),
            minFloating: isPipeline ? 1 : 1000,
            maxFloating: isPipeline ? 8 : 2008,
            numExclusivePerChannel: isPipeline ? 2 : 0,
            targetTotalBuffersPerGate: 2008);
    }

    [Theory]
    [MemberData(nameof(Parameters))]
    public void TestCalculationWithConfiguredZeroExclusiveBuffer(ResultPartitionType partitionType) =>
        CheckBuffersInGate(
            CreateGateBuffersSpec(1001, partitionType, numExclusiveBuffersPerChannel: 0),
            minFloating: 1,
            maxFloating: 8,
            numExclusivePerChannel: 0,
            targetTotalBuffersPerGate: 8);

    [Theory]
    [MemberData(nameof(Parameters))]
    public void TestConfiguredMaxRequiredBuffersPerGate(ResultPartitionType partitionType)
    {
        foreach (bool enabledTieredStorage in new[] { false, true })
        {
            Assert.Equal(
                100, GetEffectiveMaxRequiredBuffersPerGate(partitionType, 100, enabledTieredStorage));
        }
    }

    [Theory]
    [MemberData(nameof(Parameters))]
    public void TestDefaultMaxRequiredBuffersPerGate(ResultPartitionType partitionType)
    {
        foreach (bool enabledTieredStorage in new[] { false, true })
        {
            bool isStream = partitionType.IsPipelinedOrPipelinedBoundedResultPartition()
                || (partitionType.IsHybridResultPartition() && !enabledTieredStorage);
            Assert.Equal(
                isStream
                    ? DefaultMaxRequiredBuffersPerGateForStream
                    : DefaultMaxRequiredBuffersPerGateForBatch,
                GetEffectiveMaxRequiredBuffersPerGate(partitionType, null, enabledTieredStorage));
        }
    }

    /// <summary>Not in Java: a gate needs channels, at least one buffer, and one that all channels can
    /// use.</summary>
    [Fact]
    public void TestInvalidNumbers()
    {
        static GateBuffersSpec Create(int maxRequiredBuffers, int numFloatingBuffers, int numInputChannels) =>
            InputGateSpecUtils.CreateGateBuffersSpec(
                maxRequiredBuffers,
                2,
                numFloatingBuffers,
                ResultPartitionType.Pipelined,
                numInputChannels,
                enableTieredStorage: false);

        Assert.Throws<ArgumentOutOfRangeException>(() => Create(1, 8, numInputChannels: 0));
        Assert.Throws<ArgumentException>(() => Create(maxRequiredBuffers: 0, 8, 1));
        Assert.Throws<InvalidOperationException>(() => Create(1000, numFloatingBuffers: 0, 1));
        CheckBuffersInGate(
            Create(1, 1, 1),
            minFloating: 1,
            maxFloating: 3,
            numExclusivePerChannel: 0,
            targetTotalBuffersPerGate: 3);
    }

    private static void CheckBuffersInGate(
        GateBuffersSpec gateBuffersSpec,
        int minFloating,
        int maxFloating,
        int numExclusivePerChannel,
        int targetTotalBuffersPerGate)
    {
        Assert.Equal(minFloating, gateBuffersSpec.RequiredFloatingBuffers);
        Assert.Equal(maxFloating, gateBuffersSpec.TotalFloatingBuffers);
        Assert.Equal(numExclusivePerChannel, gateBuffersSpec.EffectiveExclusiveBuffersPerChannel);
        Assert.Equal(targetTotalBuffersPerGate, gateBuffersSpec.TargetTotalBuffersPerGate);
    }

    private static GateBuffersSpec CreateGateBuffersSpec(
        int numInputChannels, ResultPartitionType partitionType, int numExclusiveBuffersPerChannel = 2) =>
        InputGateSpecUtils.CreateGateBuffersSpec(
            IsPipelinedOrHybridResultPartition(partitionType)
                ? DefaultMaxRequiredBuffersPerGateForStream
                : DefaultMaxRequiredBuffersPerGateForBatch,
            numExclusiveBuffersPerChannel,
            8,
            partitionType,
            numInputChannels,
            enableTieredStorage: false);

    private static bool IsPipelinedOrHybridResultPartition(ResultPartitionType partitionType) =>
        partitionType.IsPipelinedOrPipelinedBoundedResultPartition()
            || partitionType.IsHybridResultPartition();
}
