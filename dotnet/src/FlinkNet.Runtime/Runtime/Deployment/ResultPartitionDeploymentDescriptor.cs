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
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Shuffle;
using FlinkNet.Runtime.State;

namespace FlinkNet.Runtime.Deployment;

/// <summary>Deployment descriptor for a result partition.</summary>
/// <seealso cref="ResultPartition"/>
public class ResultPartitionDeploymentDescriptor
{
    private readonly PartitionDescriptor _partitionDescriptor;

    public ResultPartitionDeploymentDescriptor(
        PartitionDescriptor partitionDescriptor, IShuffleDescriptor shuffleDescriptor, int maxParallelism)
    {
        ArgumentNullException.ThrowIfNull(partitionDescriptor);
        ArgumentNullException.ThrowIfNull(shuffleDescriptor);
        KeyGroupRangeAssignment.CheckParallelismPreconditions(maxParallelism);
        _partitionDescriptor = partitionDescriptor;
        ShuffleDescriptor = shuffleDescriptor;
        MaxParallelism = maxParallelism;
    }

    public IntermediateDataSetID ResultId => _partitionDescriptor.ResultId;

    public IntermediateResultPartitionID PartitionId => _partitionDescriptor.PartitionId;

    /// <summary>Whether the resultPartition is a broadcast edge.</summary>
    public bool IsBroadcast => _partitionDescriptor.IsBroadcast;

    public ResultPartitionType PartitionType => _partitionDescriptor.PartitionType;

    public int TotalNumberOfPartitions => _partitionDescriptor.TotalNumberOfPartitions;

    public int NumberOfSubpartitions => _partitionDescriptor.NumberOfSubpartitions;

    public bool IsNumberOfPartitionConsumerUndefined =>
        _partitionDescriptor.IsNumberOfPartitionConsumerUndefined;

    public int MaxParallelism { get; }

    public IShuffleDescriptor ShuffleDescriptor { get; }

    public override string ToString() =>
        $"ResultPartitionDeploymentDescriptor [PartitionDescriptor: {_partitionDescriptor}, "
            + $"ShuffleDescriptor: {ShuffleDescriptor}]";
}
