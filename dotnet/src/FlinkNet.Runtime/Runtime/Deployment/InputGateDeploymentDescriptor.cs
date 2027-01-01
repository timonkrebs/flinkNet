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

using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Shuffle;

namespace FlinkNet.Runtime.Deployment;

/// <summary>
/// Deployment descriptor for a single input gate instance.
///
/// <para>Each input gate consumes partitions of a single intermediate result. The consumed subpartition index
/// range is the same for each consumed partition.</para>
///
/// <para>PORT NOTE: Java serializes the descriptors of the partitions in groups, because it sends them to
/// many consumers. That follows with the deployment of tasks on other machines. Batch jobs can also read
/// different subpartitions from each partition (<c>ConsumedSubpartitionContext</c>), which follows with
/// them.</para>
/// </summary>
/// <seealso cref="SingleInputGate"/>
public class InputGateDeploymentDescriptor
{
    /// <param name="consumedResultId">the ID of the consumed intermediate result</param>
    /// <param name="consumedPartitionType">the type of the consumed partitions</param>
    /// <param name="consumedSubpartitionIndexRange">the subpartitions to read from each partition</param>
    /// <param name="shuffleDescriptors">the consumed partitions, with one input channel for each of
    /// them</param>
    public InputGateDeploymentDescriptor(
        IntermediateDataSetID consumedResultId,
        ResultPartitionType consumedPartitionType,
        IndexRange consumedSubpartitionIndexRange,
        IReadOnlyList<IShuffleDescriptor> shuffleDescriptors)
    {
        ArgumentNullException.ThrowIfNull(consumedResultId);
        ArgumentNullException.ThrowIfNull(consumedSubpartitionIndexRange);
        ArgumentNullException.ThrowIfNull(shuffleDescriptors);
        ConsumedResultId = consumedResultId;
        ConsumedPartitionType = consumedPartitionType;
        ConsumedSubpartitionIndexRange = consumedSubpartitionIndexRange;
        ShuffleDescriptors = shuffleDescriptors;
    }

    /// <summary>The ID of the consumed intermediate result. Each input gate consumes partitions of the
    /// intermediate result specified by this ID. This ID also identifies the input gate at the consuming
    /// task.</summary>
    public IntermediateDataSetID ConsumedResultId { get; }

    /// <summary>The type of the partition the input gate is going to consume.</summary>
    public ResultPartitionType ConsumedPartitionType { get; }

    /// <summary>The subpartitions that the input gate reads from each partition.</summary>
    public IndexRange ConsumedSubpartitionIndexRange { get; }

    /// <summary>The consumed partitions. There is an input channel for each of them.</summary>
    public IReadOnlyList<IShuffleDescriptor> ShuffleDescriptors { get; }

    public override string ToString() =>
        $"InputGateDeploymentDescriptor [result id: {ConsumedResultId}, consumed subpartitions: "
            + $"{ConsumedSubpartitionIndexRange}]";
}
