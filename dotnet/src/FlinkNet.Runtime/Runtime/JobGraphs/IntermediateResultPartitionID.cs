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

namespace FlinkNet.Runtime.JobGraphs;

/// <summary>Id identifying <c>IntermediateResultPartition</c>.</summary>
public class IntermediateResultPartitionID
{
    /// <summary>Creates an new random intermediate result partition ID for testing.</summary>
    [VisibleForTesting]
    public IntermediateResultPartitionID()
        : this(new IntermediateDataSetID(), -1)
    {
    }

    /// <summary>Creates an new intermediate result partition ID with
    /// <see cref="JobGraphs.IntermediateDataSetID"/> and the partition number.</summary>
    public IntermediateResultPartitionID(IntermediateDataSetID intermediateDataSetID, int partitionNumber)
    {
        IntermediateDataSetID = intermediateDataSetID;
        PartitionNumber = partitionNumber;
    }

    public int PartitionNumber { get; }

    public IntermediateDataSetID IntermediateDataSetID { get; }

    public override bool Equals(object? obj) =>
        obj is IntermediateResultPartitionID that
            && that.GetType() == GetType()
            && that.IntermediateDataSetID.Equals(IntermediateDataSetID)
            && that.PartitionNumber == PartitionNumber;

    public override int GetHashCode() => IntermediateDataSetID.GetHashCode() ^ PartitionNumber;

    public override string ToString() =>
        FormattableString.Invariant($"{IntermediateDataSetID}#{PartitionNumber}");
}
