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
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Streaming.Runtime.Partitioner;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Api.Graph;

/// <summary>Used by operator chain and represents a non-chained output of the corresponding stream
/// operator.</summary>
/// <param name="supportsUnalignedCheckpoints">Is unaligned checkpoint supported.</param>
/// <param name="sourceNodeId">ID of the producer <see cref="StreamNode"/>.</param>
/// <param name="consumerParallelism">Parallelism of the consumer vertex.</param>
/// <param name="consumerMaxParallelism">Max parallelism of the consumer vertex.</param>
/// <param name="bufferTimeout">Buffer flush timeout of this output.</param>
/// <param name="isPersistentDataSet">Whether this intermediate dataset is a persistent dataset or
/// not.</param>
/// <param name="dataSetId">ID of the produced intermediate dataset.</param>
/// <param name="outputTag">The side-output tag (if any).</param>
/// <param name="partitioner">The corresponding data partitioner.</param>
/// <param name="partitionType">Target <see cref="ResultPartitionType"/>.</param>
[Internal]
public class NonChainedOutput(
    bool supportsUnalignedCheckpoints,
    int sourceNodeId,
    int consumerParallelism,
    int consumerMaxParallelism,
    long bufferTimeout,
    bool isPersistentDataSet,
    IntermediateDataSetID dataSetId,
    OutputTag? outputTag,
    StreamPartitioner partitioner,
    ResultPartitionType partitionType)
{
    /// <summary>Is unaligned checkpoint supported.</summary>
    public bool SupportsUnalignedCheckpoints { get; } = supportsUnalignedCheckpoints;

    /// <summary>ID of the producer <see cref="StreamNode"/>.</summary>
    public int SourceNodeId { get; } = sourceNodeId;

    /// <summary>Parallelism of the consumer vertex.</summary>
    public int ConsumerParallelism { get; } = consumerParallelism;

    /// <summary>Max parallelism of the consumer vertex.</summary>
    public int ConsumerMaxParallelism { get; } = consumerMaxParallelism;

    /// <summary>Buffer flush timeout of this output.</summary>
    public long BufferTimeout { get; } = bufferTimeout;

    /// <summary>ID of the produced intermediate dataset.</summary>
    public IntermediateDataSetID DataSetId { get; } = dataSetId;

    /// <summary>ID of the produced intermediate dataset if it is a persistent one.</summary>
    public IntermediateDataSetID? PersistentDataSetId => isPersistentDataSet ? DataSetId : null;

    /// <summary>The side-output tag (if any).</summary>
    public OutputTag? OutputTag { get; } = outputTag;

    /// <summary>The corresponding data partitioner.</summary>
    public StreamPartitioner Partitioner { get; set; } = partitioner;

    /// <summary>Target <see cref="ResultPartitionType"/>.</summary>
    public ResultPartitionType PartitionType { get; set; } = partitionType;

    public override bool Equals(object? obj) =>
        ReferenceEquals(this, obj)
            || (obj is NonChainedOutput output
                && GetType() == output.GetType()
                && DataSetId.Equals(output.DataSetId));

    public override int GetHashCode() => DataSetId.GetHashCode();
}
