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
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Logger;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Io.Network.Partition;

/// <summary>
/// A result output of a task, pipelined (streamed) to the receivers.
///
/// <para>This result partition implementation is used both in batch and streaming. For streaming, it supports
/// low latency transfers (ensure data is sent within x milliseconds) or unconstrained while for batch it
/// transfers only once a buffer is full. Additionally, for streaming use this typically limits the length of
/// the buffer backlog to not have too much data in flight, while for batch we do not constrain this.</para>
///
/// <para>The PipelinedResultPartition cannot reconnect once a consumer disconnects (finished or errored).
/// Once all consumers have disconnected (released the subpartition, notified via the call
/// <see cref="OnConsumedSubpartition(int)"/>) then the partition as a whole is disposed and all buffers are
/// freed.</para>
/// </summary>
public class PipelinedResultPartition
    : BufferWritingResultPartition, ICheckpointedResultPartition, IChannelStateHolder
{
    /// <summary>The lock that guards operations which can be asynchronously propagated from the network
    /// threads.</summary>
    private readonly object _lock = new();

    /// <summary>A flag for each subpartition indicating whether the downstream task has processed all the
    /// user records.</summary>
    private readonly bool[] _allRecordsProcessedSubpartitions;

    /// <summary>The total number of subpartitions whose user records have not been fully processed by the
    /// downstream tasks yet.</summary>
    private int _numNotAllRecordsProcessedSubpartitions;

    private bool _hasNotifiedEndOfUserRecords;

    /// <summary>The future represents whether all the records has been processed by all the downstream
    /// tasks.</summary>
    private readonly TaskCompletionSource _allRecordsProcessedFuture = new();

    /// <summary>A flag for each subpartition indicating whether it was already consumed or not, to make
    /// releases idempotent.</summary>
    private readonly bool[] _consumedSubpartitions;

    /// <summary>Whether the partition itself has already released the partition.</summary>
    private bool _isDisposed;

    /// <summary>The total number of references to subpartitions of this result. The result partition can be
    /// safely released, iff the reference count is zero. Every subpartition is a user of the result as well
    /// the <see cref="PipelinedResultPartition"/> is a user itself, as it's writing to those results. Even if
    /// all consumers are released, partition can not be released until writer releases the partition as
    /// well.</summary>
    private int _numberOfUsers;

    public PipelinedResultPartition(
        string owningTaskName,
        int partitionIndex,
        ResultPartitionID partitionId,
        ResultPartitionType partitionType,
        ResultSubpartition[] subpartitions,
        int numTargetKeyGroups,
        ResultPartitionManager partitionManager,
        Func<IBufferPool> bufferPoolFactory)
        : base(
            owningTaskName,
            partitionIndex,
            partitionId,
            CheckResultPartitionType(partitionType),
            subpartitions,
            numTargetKeyGroups,
            partitionManager,
            bufferPoolFactory)
    {
        _allRecordsProcessedSubpartitions = new bool[subpartitions.Length];
        _numNotAllRecordsProcessedSubpartitions = subpartitions.Length;

        _consumedSubpartitions = new bool[subpartitions.Length];
        _numberOfUsers = subpartitions.Length + 1;
    }

    public override Task AllDataProcessedFuture => _allRecordsProcessedFuture.Task;

    public void SetChannelStateWriter(IChannelStateWriter channelStateWriter)
    {
        foreach (ResultSubpartition subpartition in AllPartitions)
        {
            if (subpartition is IChannelStateHolder channelStateHolder)
            {
                channelStateHolder.SetChannelStateWriter(channelStateWriter);
            }
        }
    }

    /// <summary>The pipelined partition releases automatically once all subpartition readers are released.
    /// That is because pipelined partitions cannot be consumed multiple times, or reconnect.</summary>
    internal override void OnConsumedSubpartition(int subpartitionIndex) =>
        DecrementNumberOfUsers(ref _consumedSubpartitions[subpartitionIndex], subpartitionIndex);

    private void DecrementNumberOfUsers(ref bool isConsumed, int? subpartitionIndex)
    {
        if (IsReleased)
        {
            return;
        }

        int remainingUnconsumed;

        // we synchronize only the bookkeeping section, to avoid holding the lock during any
        // calls into other components
        using (Synchronized.On(_lock))
        {
            if (isConsumed)
            {
                // repeated call - ignore
                return;
            }

            isConsumed = true;
            remainingUnconsumed = --_numberOfUsers;
        }

        Log.LogDebug(
            "{Partition}: Received consumed notification for subpartition {Subpartition}.",
            this,
            subpartitionIndex);

        if (remainingUnconsumed == 0)
        {
            PartitionManager.OnConsumedPartition(this);
        }
    }

    public ResultSubpartitionInfo GetCheckpointedSubpartitionInfo(int subpartitionIndex) =>
        AllPartitions[subpartitionIndex].SubpartitionInfo;

    public override void FlushAll() => FlushAllSubpartitions(finishProducers: false);

    public override void Flush(int targetSubpartition) =>
        FlushSubpartition(targetSubpartition, finishProducers: false);

    public override void NotifyEndOfData(StopMode mode)
    {
        using (Synchronized.On(_lock))
        {
            if (!_hasNotifiedEndOfUserRecords)
            {
                BroadcastEvent(new EndOfData(mode), isPriorityEvent: false);
                _hasNotifiedEndOfUserRecords = true;
            }
        }
    }

    public override void OnSubpartitionAllDataProcessed(int subpartition)
    {
        using (Synchronized.On(_lock))
        {
            if (_allRecordsProcessedSubpartitions[subpartition])
            {
                return;
            }

            _allRecordsProcessedSubpartitions[subpartition] = true;
            _numNotAllRecordsProcessedSubpartitions--;

            if (_numNotAllRecordsProcessedSubpartitions > 0)
            {
                return;
            }
        }

        // PORT NOTE: Java completes the future, and runs what depends on it, while holding the lock.
        FutureUtils.Complete(_allRecordsProcessedFuture);
    }

    public override string ToString() =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"PipelinedResultPartition {PartitionId} [{PartitionType}, "
                + $"{NumberOfSubpartitions} subpartitions, {_numberOfUsers} pending consumptions]");

    // ------------------------------------------------------------------------
    //   miscellaneous utils
    // ------------------------------------------------------------------------

    private static ResultPartitionType CheckResultPartitionType(ResultPartitionType type) =>
        type is ResultPartitionType.Pipelined
            or ResultPartitionType.PipelinedBounded
            or ResultPartitionType.PipelinedApproximate
            ? type
            : throw new ArgumentException($"{type} is not the type of a pipelined partition.");

    public void FinishReadRecoveredState(bool notifyAndBlockOnCompletion)
    {
        if (!notifyAndBlockOnCompletion)
        {
            return;
        }
        using BufferConsumer eventBufferConsumer =
            EventSerializer.ToBufferConsumer(EndOfOutputChannelStateEvent.Instance, hasPriority: false);
        for (int i = 0; i < AllPartitions.Length; i++)
        {
            if (((PipelinedSubpartition)AllPartitions[i]).IsSupportChannelStateRecover)
            {
                AddToSubpartition(i, eventBufferConsumer.Copy(), 0);
            }
        }
    }

    public BufferBuilder RequestBufferBuilderBlocking() => BufferPool.RequestBufferBuilderBlocking();

    public void AddRecovered(int subpartitionIndex, BufferConsumer bufferConsumer)
    {
        NetworkActionsLogger.TraceRecover(
            "PipelinedSubpartition#AddRecovered",
            bufferConsumer,
            OwningTaskName,
            AllPartitions[subpartitionIndex].SubpartitionInfo);
        if (AddToSubpartition(subpartitionIndex, bufferConsumer, int.MinValue)
            == ResultSubpartition.AddBufferErrorCode)
        {
            throw new IOException("Buffer consumer couldn't be added to ResultSubpartition");
        }
    }

    public override void Dispose()
    {
        // PORT NOTE: if a partition is closed twice, Java also counts it twice. It would then release the
        // partition while one of its consumers still reads from it.
        DecrementNumberOfUsers(ref _isDisposed, subpartitionIndex: null);
        base.Dispose();
    }
}
