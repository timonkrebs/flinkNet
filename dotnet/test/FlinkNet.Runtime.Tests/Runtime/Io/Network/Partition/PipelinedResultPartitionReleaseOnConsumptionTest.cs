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
using FlinkNet.Tests.Runtime.Io.Network.Buffers;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition;

/// <summary>Tests the release on consumption of <see cref="PipelinedResultPartition"/>s.</summary>
public class PipelinedResultPartitionReleaseOnConsumptionTest
{
    [Fact]
    public void TestConsumptionBasedPartitionRelease()
    {
        PipelinedResultPartition partition = CreateRegisteredPartition(2);

        partition.OnConsumedSubpartition(0);
        Assert.False(partition.IsReleased);

        partition.OnConsumedSubpartition(1);
        Assert.False(partition.IsReleased);
        partition.Dispose();
        Assert.True(partition.IsReleased);
    }

    [Fact]
    public void TestConsumptionBeforePartitionClose()
    {
        PipelinedResultPartition partition =
            new ResultPartitionBuilder { BufferPoolFactory = () => new UnpooledBufferPool() }.Build();

        partition.Setup();
        partition.EmitRecord(new byte[16], 0);
        partition.OnConsumedSubpartition(0);
        Assert.False(partition.IsReleased);
        partition.EmitRecord(new byte[16], 0);
        partition.Dispose();
        Assert.True(partition.IsReleased);
    }

    [Fact]
    public void TestMultipleReleaseCallsAreIdempotent()
    {
        PipelinedResultPartition partition = CreateRegisteredPartition(2);

        partition.OnConsumedSubpartition(0);
        partition.OnConsumedSubpartition(0);

        Assert.False(partition.IsReleased);
    }

    [Fact]
    public void TestReleaseAfterIdempotentCalls()
    {
        PipelinedResultPartition partition = CreateRegisteredPartition(2);

        partition.OnConsumedSubpartition(0);
        partition.OnConsumedSubpartition(0);
        partition.OnConsumedSubpartition(1);
        partition.Dispose();

        Assert.True(partition.IsReleased);
    }

    /// <summary>Java releases the partition here, although it has not been read yet.</summary>
    [Fact]
    public void TestDisposeTwiceDoesNotReleasePartition()
    {
        PipelinedResultPartition partition = CreateRegisteredPartition(1);

        partition.Dispose();
        partition.Dispose();
        Assert.False(partition.IsReleased);

        partition.OnConsumedSubpartition(0);
        Assert.True(partition.IsReleased);
    }

    private static PipelinedResultPartition CreateRegisteredPartition(int numberOfSubpartitions)
    {
        var manager = new ResultPartitionManager();
        PipelinedResultPartition partition = new ResultPartitionBuilder
        {
            NumberOfSubpartitions = numberOfSubpartitions,
            PartitionManager = manager,
        }.Build();
        manager.RegisterResultPartition(partition);
        return partition;
    }
}
