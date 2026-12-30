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
using FlinkNet.Core.Io;

namespace FlinkNet.Runtime.Io.Network.Api.Writer;

/// <summary>
/// A record writer based on load of downstream tasks for <c>RescalePartitioner</c> and
/// <c>RebalancePartitioner</c>.
///
/// <para>Here are clarifications for some items to provide quick understanding.</para>
///
/// <para>Two attributes are used in this class: the number of subpartitions represents the number of
/// downstream partitions that can be written to. <c>maxTraverseSize</c> represents the maximum number of
/// partitions that the current partition selector can compare when performing rescale or rebalance.</para>
///
/// <para>Why do they not share a common attribute? If the same field were shared and <c>maxTraverseSize</c>
/// were less than the number of subpartitions (e.g., 2 &lt; 6), it would result in some downstream partitions
/// (4 in this case) never being written to, which is incorrect behavior.</para>
///
/// <para>Why is it described that users cannot explicitly configure <c>maxTraverseSize</c> as 1? Users should
/// not explicitly set it to 1, as this would mean no load comparison is performed, effectively disabling the
/// adaptive partitioning feature.</para>
///
/// <para>Why the internal value of <c>maxTraverseSize</c> may become 1: this is reasonable if and only if the
/// number of downstream partitions is exactly 1 (since no comparison is needed). This situation can arise
/// from framework behaviors such as the <c>AdaptiveScheduler</c>, which are not directly controlled by
/// users.</para>
/// </summary>
/// <typeparam name="T">The type of IIOReadableWritable records.</typeparam>
[Internal]
public sealed class AdaptiveLoadBasedRecordWriter<T> : RecordWriter<T>
    where T : IIOReadableWritable
{
    private readonly int _maxTraverseSize;

    private int _currentChannel = -1;

    internal AdaptiveLoadBasedRecordWriter(
        IResultPartitionWriter writer, long timeout, string? taskName, int maxTraverseSize)
        : base(writer, timeout, taskName)
    {
        _maxTraverseSize = Math.Min(maxTraverseSize, NumberOfSubpartitions);
    }

    public override void Emit(T record)
    {
        CheckErroneous();
        _currentChannel = GetIdlestChannelIndex();
        TargetPartition.EmitRecord(RecordWriter.SerializeRecord(Serializer, record), _currentChannel);
        if (FlushAlways)
        {
            TargetPartition.Flush(_currentChannel);
        }
    }

    [VisibleForTesting]
    internal int GetIdlestChannelIndex()
    {
        int bestChannelBuffersCount = int.MaxValue;
        long bestChannelBytesInQueue = long.MaxValue;
        int bestChannel = 0;
        for (int i = 1; i <= _maxTraverseSize; i++)
        {
            int candidateChannel = (_currentChannel + i) % NumberOfSubpartitions;
            int candidateChannelBuffersCount = TargetPartition.GetBuffersCountUnsafe(candidateChannel);
            long candidateChannelBytesInQueue = TargetPartition.GetBytesInQueueUnsafe(candidateChannel);

            if (candidateChannelBuffersCount == 0)
            {
                // If there isn't any pending data in the current channel, choose this channel
                // directly.
                return candidateChannel;
            }

            if (candidateChannelBuffersCount < bestChannelBuffersCount
                || (candidateChannelBuffersCount == bestChannelBuffersCount
                    && candidateChannelBytesInQueue < bestChannelBytesInQueue))
            {
                bestChannel = candidateChannel;
                bestChannelBuffersCount = candidateChannelBuffersCount;
                bestChannelBytesInQueue = candidateChannelBytesInQueue;
            }
        }
        return bestChannel;
    }

    /// <summary>Copy from <see cref="ChannelSelectorRecordWriter{T}.BroadcastEmit"/>.</summary>
    public override void BroadcastEmit(T record)
    {
        CheckErroneous();

        // Emitting to all channels in a for loop can be better than calling
        // IResultPartitionWriter.BroadcastRecord because the BroadcastRecord
        // method incurs extra overhead.
        ReadOnlySpan<byte> serializedRecord = RecordWriter.SerializeRecord(Serializer, record);
        for (int channelIndex = 0; channelIndex < NumberOfSubpartitions; channelIndex++)
        {
            Emit(serializedRecord, channelIndex);
        }

        if (FlushAlways)
        {
            FlushAll();
        }
    }
}
