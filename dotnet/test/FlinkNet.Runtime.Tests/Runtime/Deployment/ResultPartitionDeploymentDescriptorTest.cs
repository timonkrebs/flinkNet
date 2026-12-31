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

using FlinkNet.Runtime.ClusterFramework.Types;
using FlinkNet.Runtime.Deployment;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Shuffle;
using Xunit;

namespace FlinkNet.Tests.Runtime.Deployment;

/// <summary>Tests for the <see cref="ResultPartitionDeploymentDescriptor"/>. Java's tests also serialize it,
/// which isn't needed within one process.</summary>
public class ResultPartitionDeploymentDescriptorTest
{
    private static readonly IntermediateDataSetID ResultId = new();

    private static readonly IntermediateResultPartitionID PartitionId = new(ResultId, 3);

    [Fact]
    public void TestValues()
    {
        var location = ResourceID.Generate();
        var resultPartitionID = new ResultPartitionID(PartitionId, ExecutionAttemptID.RandomId());
        PartitionDescriptor partitionDescriptor = CreatePartitionDescriptor();
        var shuffleDescriptor = new NettyShuffleDescriptor(location, resultPartitionID);

        var descriptor = new ResultPartitionDeploymentDescriptor(partitionDescriptor, shuffleDescriptor, 128);

        Assert.Equal(ResultId, descriptor.ResultId);
        Assert.Equal(PartitionId, descriptor.PartitionId);
        Assert.Equal(12, descriptor.TotalNumberOfPartitions);
        Assert.Equal(24, descriptor.NumberOfSubpartitions);
        Assert.Equal(ResultPartitionType.PipelinedBounded, descriptor.PartitionType);
        Assert.True(descriptor.IsBroadcast);
        Assert.True(descriptor.IsNumberOfPartitionConsumerUndefined);
        Assert.Equal(128, descriptor.MaxParallelism);
        Assert.Same(shuffleDescriptor, descriptor.ShuffleDescriptor);

        Assert.True(partitionDescriptor.IsAllToAllDistribution);
        Assert.Equal(10, partitionDescriptor.ConnectionIndex);
        Assert.Equal(
            $"PartitionDescriptor [result id: {ResultId}, partition id: {ResultId}#3, partition type: "
                + "PipelinedBounded, subpartitions: 24, connection index: 10, is broadcast: true, is "
                + "all-to-all distribution: true]",
            partitionDescriptor.ToString());

        Assert.Equal(resultPartitionID, shuffleDescriptor.ResultPartitionID);
        Assert.Equal(location, shuffleDescriptor.StoresLocalResourcesOn);
        Assert.True(shuffleDescriptor.IsLocalTo(new ResourceID(location.ResourceIdString)));
        Assert.False(shuffleDescriptor.IsLocalTo(ResourceID.Generate()));
    }

    [Theory]
    [InlineData(0, 1, 1)]
    [InlineData(1, 0, 1)]
    [InlineData(1, 1, 0)]
    [InlineData(1, 1, (1 << 15) + 1)]
    public void TestInvalidValues(int totalNumberOfPartitions, int numberOfSubpartitions, int maxParallelism)
    {
        var shuffleDescriptor = new NettyShuffleDescriptor(ResourceID.Generate(), new ResultPartitionID());
        Assert.ThrowsAny<ArgumentException>(
            () => new ResultPartitionDeploymentDescriptor(
                CreatePartitionDescriptor(totalNumberOfPartitions, numberOfSubpartitions),
                shuffleDescriptor,
                maxParallelism));
    }

    private static PartitionDescriptor CreatePartitionDescriptor(
        int totalNumberOfPartitions = 12, int numberOfSubpartitions = 24) =>
        new(
            ResultId,
            totalNumberOfPartitions,
            PartitionId,
            ResultPartitionType.PipelinedBounded,
            numberOfSubpartitions,
            connectionIndex: 10,
            isBroadcast: true,
            isAllToAllDistribution: true,
            isNumberOfPartitionConsumerUndefined: true);
}
