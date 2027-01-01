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

using System.Globalization;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.JobGraphs;

namespace FlinkNet.Runtime.Shuffle;

/// <summary>Partition descriptor for <c>ShuffleMaster</c> to obtain
/// <see cref="IShuffleDescriptor"/>.</summary>
public class PartitionDescriptor
{
    public PartitionDescriptor(
        IntermediateDataSetID resultId,
        int totalNumberOfPartitions,
        IntermediateResultPartitionID partitionId,
        ResultPartitionType partitionType,
        int numberOfSubpartitions,
        int connectionIndex,
        bool isBroadcast,
        bool isAllToAllDistribution,
        bool isNumberOfPartitionConsumerUndefined)
    {
        ArgumentNullException.ThrowIfNull(resultId);
        ArgumentOutOfRangeException.ThrowIfLessThan(totalNumberOfPartitions, 1);
        ArgumentNullException.ThrowIfNull(partitionId);
        ArgumentOutOfRangeException.ThrowIfLessThan(numberOfSubpartitions, 1);

        ResultId = resultId;
        TotalNumberOfPartitions = totalNumberOfPartitions;
        PartitionId = partitionId;
        PartitionType = partitionType;
        NumberOfSubpartitions = numberOfSubpartitions;
        ConnectionIndex = connectionIndex;
        IsBroadcast = isBroadcast;
        IsAllToAllDistribution = isAllToAllDistribution;
        IsNumberOfPartitionConsumerUndefined = isNumberOfPartitionConsumerUndefined;
    }

    /// <summary>The ID of the result this partition belongs to.</summary>
    public IntermediateDataSetID ResultId { get; }

    /// <summary>The total number of partitions for the result.</summary>
    public int TotalNumberOfPartitions { get; }

    /// <summary>The ID of the partition.</summary>
    public IntermediateResultPartitionID PartitionId { get; }

    /// <summary>The type of the partition.</summary>
    public ResultPartitionType PartitionType { get; }

    /// <summary>The number of subpartitions.</summary>
    public int NumberOfSubpartitions { get; }

    /// <summary>Connection index to identify this partition of intermediate result.</summary>
    internal int ConnectionIndex { get; }

    /// <summary>Whether the intermediate result is a broadcast result.</summary>
    public bool IsBroadcast { get; }

    /// <summary>Whether each consumer reads from all partitions of the intermediate result.</summary>
    public bool IsAllToAllDistribution { get; }

    public bool IsNumberOfPartitionConsumerUndefined { get; }

    public override string ToString() => string.Create(
        CultureInfo.InvariantCulture,
        $"PartitionDescriptor [result id: {ResultId}, partition id: {PartitionId}, partition type: "
            + $"{PartitionType}, subpartitions: {NumberOfSubpartitions}, connection index: "
            + $"{ConnectionIndex}, is broadcast: {ToText(IsBroadcast)}, is all-to-all distribution: "
            + $"{ToText(IsAllToAllDistribution)}]");

    private static string ToText(bool value) => value ? "true" : "false";
}
