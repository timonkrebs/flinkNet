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
using FlinkNet.Runtime.Deployment;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Shuffle;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Io.Network.Partition;

/// <summary>
/// Factory for <see cref="ResultPartition"/>.
///
/// <para>PORT NOTE: only pipelined partitions are supported so far. The others, which write their data to
/// files, follow with batch jobs.</para>
/// </summary>
public class ResultPartitionFactory(
    ResultPartitionManager partitionManager,
    IBufferPoolFactory bufferPoolFactory,
    int configuredNetworkBuffersPerChannel,
    int floatingNetworkBuffersPerGate,
    int startingBufferSize,
    int maxBuffersPerChannel,
    int maxOverdraftBuffersPerGate)
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(ResultPartitionFactory));

    /// <summary>Creates a partition with a buffer pool of a suitable size.</summary>
    public ResultPartition Create(
        string taskNameWithSubtaskAndId, int partitionIndex, ResultPartitionDeploymentDescriptor desc)
    {
        ResultPartition partition = Create(
            taskNameWithSubtaskAndId,
            partitionIndex,
            desc.ShuffleDescriptor.ResultPartitionID,
            desc.PartitionType,
            desc.NumberOfSubpartitions,
            desc.MaxParallelism,
            CreateBufferPoolFactory(desc.NumberOfSubpartitions, desc.PartitionType));
        partition.IsNumberOfPartitionConsumerUndefined = desc.IsNumberOfPartitionConsumerUndefined;
        return partition;
    }

    [VisibleForTesting]
    public ResultPartition Create(
        string taskNameWithSubtaskAndId,
        int partitionIndex,
        ResultPartitionID id,
        ResultPartitionType type,
        int numberOfSubpartitions,
        int maxParallelism,
        Func<IBufferPool> bufferPoolFactory)
    {
        if (type is not (ResultPartitionType.Pipelined
            or ResultPartitionType.PipelinedBounded
            or ResultPartitionType.PipelinedApproximate))
        {
            throw new NotSupportedException($"Partitions of the type {type} are not supported yet.");
        }

        var subpartitions = new ResultSubpartition[numberOfSubpartitions];
        var partition = new PipelinedResultPartition(
            taskNameWithSubtaskAndId,
            partitionIndex,
            id,
            type,
            subpartitions,
            maxParallelism,
            partitionManager,
            bufferPoolFactory);

        for (int i = 0; i < subpartitions.Length; i++)
        {
            subpartitions[i] = type == ResultPartitionType.PipelinedApproximate
                ? new PipelinedApproximateSubpartition(
                    i, configuredNetworkBuffersPerChannel, startingBufferSize, partition)
                : new PipelinedSubpartition(
                    i, configuredNetworkBuffersPerChannel, startingBufferSize, partition);
        }

        Log.LogDebug("{TaskName}: Initialized {Partition}", taskNameWithSubtaskAndId, partition);

        return partition;
    }

    /// <summary>
    /// The minimum pool size should be <c>numberOfSubpartitions + 1</c> for two considerations:
    ///
    /// <para>1. StreamTask can only process input if there is at-least one available buffer on output side,
    /// so it might cause stuck problem if the minimum pool size is exactly equal to the number of
    /// subpartitions, because every subpartition might maintain a partial unfilled buffer.</para>
    ///
    /// <para>2. Increases one more buffer for every output LocalBufferPool to avoid performance regression if
    /// processing input is based on at-least one buffer available on output side.</para>
    /// </summary>
    [VisibleForTesting]
    internal Func<IBufferPool> CreateBufferPoolFactory(int numberOfSubpartitions, ResultPartitionType type) =>
        () =>
        {
            (int min, int max) = NettyShuffleUtils.GetMinMaxNetworkBuffersPerResultPartition(
                configuredNetworkBuffersPerChannel,
                floatingNetworkBuffersPerGate,
                numberOfSubpartitions,
                type);

            return bufferPoolFactory.CreateBufferPool(
                min,
                max,
                numberOfSubpartitions,
                maxBuffersPerChannel,
                type.IsPipelinedOrPipelinedBoundedResultPartition() ? maxOverdraftBuffersPerGate : 0);
        };
}
