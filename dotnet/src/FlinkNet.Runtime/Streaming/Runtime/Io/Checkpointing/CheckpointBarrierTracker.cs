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
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.JobGraphs.Tasks;
using FlinkNet.Util.Clocks;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Streaming.Runtime.Io.Checkpointing;

/// <summary>
/// The <see cref="CheckpointBarrierTracker"/> keeps track of what checkpoint barriers have been received from
/// which input channels. Once it has observed all checkpoint barriers for a checkpoint ID, it notifies its
/// listener of a completed checkpoint.
///
/// <para>Unlike the <see cref="SingleCheckpointBarrierHandler"/>, the BarrierTracker does not block the input
/// channels that have sent barriers, so it cannot be used to gain "exactly-once" processing guarantees. It
/// can, however, be used to gain "at least once" processing guarantees.</para>
///
/// <para>NOTE: This implementation strictly assumes that newer checkpoints have higher checkpoint
/// IDs.</para>
/// </summary>
/// <param name="totalNumberOfInputChannels">The number of channels that send barriers.</param>
/// <param name="toNotifyOnCheckpoint">The task that gets to know when a checkpoint can be taken.</param>
/// <param name="clock">Measures the alignment.</param>
/// <param name="enableCheckpointAfterTasksFinished">Whether there are checkpoints after some of the tasks
/// have finished.</param>
[Internal]
public class CheckpointBarrierTracker(
    int totalNumberOfInputChannels,
    ICheckpointableTask toNotifyOnCheckpoint,
    Clock clock,
    bool enableCheckpointAfterTasksFinished)
    : CheckpointBarrierHandler(toNotifyOnCheckpoint, clock, enableCheckpointAfterTasksFinished)
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(CheckpointBarrierTracker));

    /// <summary>The tracker tracks a maximum number of checkpoints, for which some, but not all barriers have
    /// yet arrived.</summary>
    private const int MaxCheckpointsToTrack = 50;

    /// <summary>All checkpoints for which some (but not all) barriers have been received, and that are not
    /// yet known to be subsumed by newer checkpoints. The oldest one is the first.</summary>
    private readonly List<CheckpointBarrierCount> _pendingCheckpoints = [];

    /// <summary>The highest checkpoint ID encountered so far.</summary>
    private long _latestPendingCheckpointId = -1;

    /// <summary>The number of open channels.</summary>
    [VisibleForTesting]
    internal int NumOpenChannels { get; private set; } = totalNumberOfInputChannels;

    public override long LatestCheckpointId =>
        _pendingCheckpoints.Count == 0 ? -1 : _pendingCheckpoints[^1].CheckpointId;

    protected internal override bool IsCheckpointPending => _pendingCheckpoints.Count > 0;

    [VisibleForTesting]
    internal IReadOnlyList<long> GetPendingCheckpointIds() =>
        [.. _pendingCheckpoints.Select(checkpoint => checkpoint.CheckpointId)];

    public override void ProcessBarrier(
        CheckpointBarrier receivedBarrier, InputChannelInfo channelInfo, bool isRpcTriggered)
    {
        long barrierId = receivedBarrier.Id;

        // fast path for single channel trackers. We only go with the fast path for new checkpoints, otherwise
        // we might met with the case that
        // 1. Received barrier from channel 0 (2 in total) and start a new checkpoint.
        // 2. Received EndOfPartition from channel 0.
        // 3. Received barrier from channel 1.
        // In this case we should finish the existing pending checkpoint.
        if (barrierId > _latestPendingCheckpointId && NumOpenChannels == 1)
        {
            MarkAlignmentStartAndEnd(barrierId, receivedBarrier.Timestamp);
            NotifyCheckpoint(receivedBarrier);
            return;
        }

        // general path for multiple input channels
        Log.LogDebug(
            "Received barrier for checkpoint {CheckpointId} from channel {ChannelInfo}",
            barrierId,
            channelInfo);

        // find the checkpoint barrier in the queue of pending barriers
        int position = _pendingCheckpoints.FindIndex(pending => pending.CheckpointId == barrierId);
        if (position >= 0)
        {
            // add one to the count to that barrier and check for completion
            CheckpointBarrierCount barrierCount = _pendingCheckpoints[position];
            if (barrierCount.MarkChannelAligned(channelInfo))
            {
                CompleteCheckpoint(position);
            }
        }
        else if (barrierId > _latestPendingCheckpointId)
        {
            // first barrier for that checkpoint ID
            // add it only if it is newer than the latest checkpoint.
            // if it is not newer than the latest checkpoint ID, then there cannot be a successful checkpoint
            // for that ID anyways
            MarkAlignmentStart(barrierId, receivedBarrier.Timestamp);
            _latestPendingCheckpointId = barrierId;
            _pendingCheckpoints.Add(
                new CheckpointBarrierCount(barrierId, receivedBarrier, channelInfo, NumOpenChannels));

            // make sure we do not track too many checkpoints
            if (_pendingCheckpoints.Count > MaxCheckpointsToTrack)
            {
                _pendingCheckpoints.RemoveAt(0);
            }
        }
    }

    /// <summary>All barriers of a checkpoint have arrived. It can be triggered, unless it has been
    /// aborted.</summary>
    private void CompleteCheckpoint(int position)
    {
        CheckpointBarrierCount barrierCount = _pendingCheckpoints[position];

        // first, remove this checkpoint and all all prior pending checkpoints (which are now subsumed)
        _pendingCheckpoints.RemoveRange(0, position + 1);

        // notify the listener
        if (!barrierCount.IsAborted)
        {
            TriggerCheckpointOnAligned(barrierCount);
        }
    }

    public override void ProcessBarrierAnnouncement(
        CheckpointBarrier announcedBarrier, int sequenceNumber, InputChannelInfo channelInfo)
    {
        // Ignore
    }

    public override void ProcessCancellationBarrier(
        CancelCheckpointMarker cancelBarrier, InputChannelInfo channelInfo)
    {
        long checkpointId = cancelBarrier.CheckpointId;
        Log.LogDebug("Received cancellation barrier for checkpoint {CheckpointId}", checkpointId);

        // fast path for single channel trackers. We only go with the fast path for new checkpoints, otherwise
        // we might met with the case that
        // 1. Received barrier from channel 0 (2 in total) and start a new checkpoint.
        // 2. Received EndOfPartition from channel 0.
        // 3. Received cancellation barrier from channel 1.
        // In this case we should cleanup the existing pending checkpoint.
        if (checkpointId > _latestPendingCheckpointId && NumOpenChannels == 1)
        {
            ResetAlignment();
            NotifyAbortOnCancellationBarrier(checkpointId);
            return;
        }

        // -- general path for multiple input channels --

        // find the checkpoint barrier in the queue of pending barriers
        // while doing this we "abort" all checkpoints before that one
        while (_pendingCheckpoints.Count > 0 && _pendingCheckpoints[0].CheckpointId < checkpointId)
        {
            CheckpointBarrierCount subsumed = _pendingCheckpoints[0];
            _pendingCheckpoints.RemoveAt(0);
            if (subsumed.MarkAborted())
            {
                // abort the subsumed checkpoints if not already done
                NotifyAbortOnCancellationBarrier(subsumed.CheckpointId);
            }
        }

        if (_pendingCheckpoints.Count > 0 && _pendingCheckpoints[0].CheckpointId == checkpointId)
        {
            CheckpointBarrierCount barrierCount = _pendingCheckpoints[0];

            // make sure the checkpoint is remembered as aborted
            if (barrierCount.MarkAborted())
            {
                // this was the first time the checkpoint was aborted - notify
                NotifyAbortOnCancellationBarrier(checkpointId);
            }

            // we still count the barriers to be able to remove the entry once all barriers have been seen
            if (barrierCount.MarkChannelAligned(channelInfo))
            {
                // we can remove this entry
                _pendingCheckpoints.RemoveAt(0);
            }
        }
        else if (checkpointId > _latestPendingCheckpointId)
        {
            NotifyAbortOnCancellationBarrier(checkpointId);

            _latestPendingCheckpointId = checkpointId;

            var abortedMarker = new CheckpointBarrierCount(
                checkpointId, pendingCheckpoint: null, channelInfo, NumOpenChannels);
            abortedMarker.MarkAborted();
            _pendingCheckpoints.Add(abortedMarker);

            // we have removed all other pending checkpoint barrier counts --> no need to check that we don't
            // exceed the maximum checkpoints to track
        }
        else
        {
            // trailing cancellation barrier which was already cancelled
        }
    }

    public override void ProcessEndOfPartition(InputChannelInfo channelInfo)
    {
        NumOpenChannels--;

        if (IsCheckpointAfterTasksFinishedEnabled)
        {
            CheckAlignmentOnEndOfPartition(channelInfo);
            return;
        }

        while (_pendingCheckpoints.Count > 0)
        {
            CheckpointBarrierCount barrierCount = _pendingCheckpoints[0];
            _pendingCheckpoints.RemoveAt(0);
            if (barrierCount.MarkAborted())
            {
                NotifyAbort(
                    barrierCount.CheckpointId,
                    new CheckpointException(CheckpointFailureReason.CheckpointDeclinedInputEndOfStream));
            }
        }

        ResetAlignment();
    }

    private void CheckAlignmentOnEndOfPartition(InputChannelInfo channelInfo)
    {
        // Finds the latest pending checkpoints that only waits for this channel.
        for (int position = _pendingCheckpoints.Count - 1; position >= 0; position--)
        {
            if (_pendingCheckpoints[position].MarkChannelAligned(channelInfo))
            {
                CompleteCheckpoint(position);
                return;
            }
        }
    }

    private void TriggerCheckpointOnAligned(CheckpointBarrierCount barrierCount)
    {
        Log.LogDebug(
            "All the channels are aligned for checkpoint {CheckpointId}", barrierCount.CheckpointId);

        // Only one calculation of the alignment time at once is supported right now.
        if (barrierCount.CheckpointId == _latestPendingCheckpointId)
        {
            MarkAlignmentEnd();
        }

        NotifyCheckpoint(
            barrierCount.PendingCheckpoint
                ?? throw new InvalidOperationException(
                    "Pending checkpoint barrier must exists for non-aborted checkpoints."));
    }

    /// <summary>Simple class for a checkpoint ID with a barrier counter.</summary>
    private sealed class CheckpointBarrierCount(
        long checkpointId,
        CheckpointBarrier? pendingCheckpoint,
        InputChannelInfo channelInfo,
        int targetChannelCount)
    {
        private readonly HashSet<InputChannelInfo> _alignedChannels = [channelInfo];

        public long CheckpointId => checkpointId;

        /// <summary>The barrier, or null if the checkpoint has been aborted before any barrier
        /// arrived.</summary>
        public CheckpointBarrier? PendingCheckpoint => pendingCheckpoint;

        public bool IsAborted { get; private set; }

        /// <returns>whether the barrier has arrived from all channels</returns>
        public bool MarkChannelAligned(InputChannelInfo inputChannelInfo)
        {
            _alignedChannels.Add(inputChannelInfo);
            return _alignedChannels.Count == targetChannelCount;
        }

        /// <returns>whether the checkpoint has not been aborted before</returns>
        public bool MarkAborted()
        {
            bool firstAbort = !IsAborted;
            IsAborted = true;
            return firstAbort;
        }
    }
}
