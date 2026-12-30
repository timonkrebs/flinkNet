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

using FlinkNet.Annotations;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.JobGraphs;

namespace FlinkNet.Runtime.Io.Network.Partition;

/// <summary>
/// Runtime identifier of a produced <c>IntermediateResultPartition</c>.
///
/// <para>In failure cases the <see cref="IntermediateResultPartitionID"/> is not enough to uniquely identify
/// a result partition. It needs to be associated with the producing task as well to ensure correct tracking
/// of failed/restarted tasks.</para>
/// </summary>
public sealed class ResultPartitionID
{
    [VisibleForTesting]
    public ResultPartitionID()
        : this(new IntermediateResultPartitionID(), ExecutionAttemptID.RandomId())
    {
    }

    public ResultPartitionID(IntermediateResultPartitionID partitionId, ExecutionAttemptID producerId)
    {
        ArgumentNullException.ThrowIfNull(partitionId);
        ArgumentNullException.ThrowIfNull(producerId);
        PartitionId = partitionId;
        ProducerId = producerId;
    }

    public IntermediateResultPartitionID PartitionId { get; }

    public ExecutionAttemptID ProducerId { get; }

    public override bool Equals(object? obj) =>
        obj is ResultPartitionID that
            && that.PartitionId.Equals(PartitionId)
            && that.ProducerId.Equals(ProducerId);

    public override int GetHashCode() => PartitionId.GetHashCode() ^ ProducerId.GetHashCode();

    public override string ToString() => $"{PartitionId}@{ProducerId}";
}
