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
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Tests.Runtime.Deployment;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition;

/// <summary>Tests for the <see cref="ResultPartitionFactory"/>.</summary>
public class ResultPartitionFactoryTest
{
    [Fact]
    public void TestPipelinedSubpartitionsCreated()
    {
        foreach (ResultPartitionType type in new[]
                 {
                     ResultPartitionType.Pipelined,
                     ResultPartitionType.PipelinedBounded,
                 })
        {
            PipelinedResultPartition resultPartition = CreateResultPartition(
                type, new NetworkBufferPool(1, 64));
            Assert.Equal(type, resultPartition.PartitionType);
            Assert.IsType<PipelinedSubpartition>(Assert.Single(resultPartition.AllPartitions));
        }
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestPipelinedApproximateSubpartitionsCreated() =>
        Assert.IsType<PipelinedApproximateSubpartition>(
            Assert.Single(
                CreateResultPartition(ResultPartitionType.PipelinedApproximate, new NetworkBufferPool(1, 64))
                    .AllPartitions));

    /// <summary>Not in Java: the partitions of batch jobs follow later.</summary>
    [Theory]
    [InlineData(ResultPartitionType.Blocking)]
    [InlineData(ResultPartitionType.BlockingPersistent)]
    [InlineData(ResultPartitionType.HybridFull)]
    [InlineData(ResultPartitionType.HybridSelective)]
    public void TestUnsupportedTypes(ResultPartitionType type) =>
        Assert.Throws<NotSupportedException>(() => CreateResultPartition(type, new NetworkBufferPool(1, 64)));

    /// <summary>Not in Java: the size of the pool of a partition depends on its type and its
    /// subpartitions.</summary>
    [Theory]
    [InlineData(ResultPartitionType.Pipelined, int.MaxValue)]
    [InlineData(ResultPartitionType.PipelinedBounded, 3 * 2 + 8)]
    [InlineData(ResultPartitionType.PipelinedApproximate, 3 * 2 + 8)]
    public void TestBufferPool(ResultPartitionType type, int expectedMaxNumberOfMemorySegments)
    {
        var networkBufferPool = new NetworkBufferPool(100, 64);
        PipelinedResultPartition resultPartition =
            CreateResultPartition(type, networkBufferPool, numberOfSubpartitions: 3);
        resultPartition.Setup();

        IBufferPool bufferPool = resultPartition.BufferPool;
        Assert.Equal(3 + 1, bufferPool.NumberOfRequiredMemorySegments);
        Assert.Equal(expectedMaxNumberOfMemorySegments, bufferPool.MaxNumberOfMemorySegments);
        Assert.Equal(
            type != ResultPartitionType.PipelinedApproximate ? 5 : 0, bufferPool.MaxOverdraftBuffersPerGate);
        resultPartition.Dispose();
        networkBufferPool.Destroy();
    }

    private static PipelinedResultPartition CreateResultPartition(
        ResultPartitionType type, NetworkBufferPool networkBufferPool, int numberOfSubpartitions = 1)
    {
        var factory = new ResultPartitionFactory(
            new ResultPartitionManager(),
            networkBufferPool,
            configuredNetworkBuffersPerChannel: 2,
            floatingNetworkBuffersPerGate: 8,
            startingBufferSize: 64,
            maxBuffersPerChannel: int.MaxValue,
            maxOverdraftBuffersPerGate: 5);
        return Assert.IsType<PipelinedResultPartition>(
            factory.Create(
                "test",
                0,
                DeploymentTestUtils.CreatePartitionDescriptor(
                    ResourceID.Generate(), numberOfSubpartitions, type: type)));
    }
}
