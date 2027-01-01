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

namespace FlinkNet.Tests.Runtime.Deployment;

/// <summary>Creates the descriptors of partitions and gates, as the scheduler does.</summary>
public static class DeploymentTestUtils
{
    /// <param name="location">the TaskManager of the producer</param>
    /// <param name="numberOfSubpartitions">the number of consumers</param>
    /// <param name="partitionId">the id of the partition, or null for a random one</param>
    /// <param name="type">the type of the partition</param>
    /// <param name="isNumberOfPartitionConsumerUndefined">whether the consumers aren't known yet</param>
    public static ResultPartitionDeploymentDescriptor CreatePartitionDescriptor(
        ResourceID location,
        int numberOfSubpartitions = 1,
        ResultPartitionID? partitionId = null,
        ResultPartitionType type = ResultPartitionType.PipelinedBounded,
        bool isNumberOfPartitionConsumerUndefined = false)
    {
        partitionId ??= new ResultPartitionID();
        return new ResultPartitionDeploymentDescriptor(
            new PartitionDescriptor(
                partitionId.PartitionId.IntermediateDataSetID,
                totalNumberOfPartitions: 1,
                partitionId.PartitionId,
                type,
                numberOfSubpartitions,
                connectionIndex: 0,
                isBroadcast: false,
                isAllToAllDistribution: true,
                isNumberOfPartitionConsumerUndefined),
            new NettyShuffleDescriptor(location, partitionId),
            maxParallelism: 128);
    }

    /// <summary>Describes a gate that reads the same subpartitions from each of the given
    /// partitions.</summary>
    /// <param name="location">the TaskManager of the producers</param>
    /// <param name="subpartitions">the subpartitions to read</param>
    /// <param name="partitionIds">the partitions to read</param>
    /// <param name="type">the type of the partitions</param>
    public static InputGateDeploymentDescriptor CreateGateDescriptor(
        ResourceID location,
        IndexRange subpartitions,
        IEnumerable<ResultPartitionID> partitionIds,
        ResultPartitionType type = ResultPartitionType.PipelinedBounded) =>
        new(
            new IntermediateDataSetID(),
            type,
            subpartitions,
            [.. partitionIds.Select(partitionId => new NettyShuffleDescriptor(location, partitionId))]);
}
