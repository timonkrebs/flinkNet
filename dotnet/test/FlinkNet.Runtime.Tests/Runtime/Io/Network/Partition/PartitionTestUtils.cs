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

using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition;

/// <summary>Creates partitions for tests, and checks what happens if they are used in a wrong way.</summary>
public static class PartitionTestUtils
{
    public static PipelinedResultPartition CreatePartition(
        ResultPartitionType type = ResultPartitionType.PipelinedBounded) =>
        new ResultPartitionBuilder { PartitionType = type }.Build();

    /// <summary>Creates a partition that takes its buffers from the given pool.</summary>
    public static PipelinedResultPartition CreatePartition(
        NetworkBufferPool networkBufferPool,
        ResultPartitionType type,
        int numChannels,
        ResultPartitionManager? partitionManager = null) =>
        new ResultPartitionBuilder
        {
            PartitionManager = partitionManager ?? new ResultPartitionManager(),
            NetworkBuffersPerChannel = 2,
            FloatingNetworkBuffersPerGate = 8,
            NetworkBufferPool = networkBufferPool,
            PartitionType = type,
            NumberOfSubpartitions = numChannels,
        }.Build();

    /// <summary>Creates a partition with its own pool of ten buffers, which is ready to use.</summary>
    public static PipelinedResultPartition CreatePartitionWithBuffers(
        int bufferSize, ResultPartitionType type = ResultPartitionType.Pipelined, int numChannels = 2)
    {
        PipelinedResultPartition partition =
            CreatePartition(new NetworkBufferPool(10, bufferSize), type, numChannels);
        partition.Setup();
        return partition;
    }

    public static void VerifyCreateSubpartitionViewThrowsException(
        IResultPartitionProvider partitionManager, ResultPartitionID partitionId)
    {
        PartitionNotFoundException exception = Assert.Throws<PartitionNotFoundException>(
            () => partitionManager.CreateSubpartitionView(
                partitionId, new ResultSubpartitionIndexSet(0), new NoOpBufferAvailabilityListener()));
        Assert.Equal(partitionId, exception.PartitionId);
    }
}
