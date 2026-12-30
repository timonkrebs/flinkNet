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

namespace FlinkNet.Tests.Runtime.Io.Network.Partition;

/// <summary>Utility class to encapsulate the logic of building a <see cref="ResultPartition"/>
/// instance.</summary>
public sealed class ResultPartitionBuilder
{
    public ResultPartitionID PartitionId { get; init; } = new();

    public ResultPartitionType PartitionType { get; init; } = ResultPartitionType.Pipelined;

    public int PartitionIndex { get; init; }

    public int NumberOfSubpartitions { get; init; } = 1;

    public ResultPartitionManager PartitionManager { get; init; } = new();

    public NetworkBufferPool NetworkBufferPool { get; init; } = new(2, 1);

    public int NetworkBuffersPerChannel { get; init; } = 1;

    public int FloatingNetworkBuffersPerGate { get; init; } = 1;

    public Func<IBufferPool>? BufferPoolFactory { get; init; }

    public PipelinedResultPartition Build()
    {
        var resultPartitionFactory = new ResultPartitionFactory(
            PartitionManager,
            NetworkBufferPool,
            NetworkBuffersPerChannel,
            FloatingNetworkBuffersPerGate,
            startingBufferSize: int.MaxValue,
            maxBuffersPerChannel: int.MaxValue,
            maxOverdraftBuffersPerGate: 5);

        return (PipelinedResultPartition)resultPartitionFactory.Create(
            "Result Partition task",
            PartitionIndex,
            PartitionId,
            PartitionType,
            NumberOfSubpartitions,
            maxParallelism: 1,
            BufferPoolFactory ?? resultPartitionFactory.CreateBufferPoolFactory(
                NumberOfSubpartitions, PartitionType));
    }
}
