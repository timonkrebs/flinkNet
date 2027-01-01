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
using FlinkNet.Annotations;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.JobGraphs.Tasks;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Util.Clocks;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Streaming.Runtime.Io.Checkpointing;

/// <summary>
/// <see cref="SingleCheckpointBarrierHandler"/> is used for triggering checkpoint while reading the first
/// barrier and keeping track of the number of received barriers and consumed barriers. It can handle/track
/// just single checkpoint at a time. The behaviour when to actually trigger the checkpoint and what the
/// <see cref="ICheckpointableInput"/> should do is controlled by a state machine.
///
/// <para>This class is not thread safe.</para>
/// </summary>
[Internal]
public class SingleCheckpointBarrierHandler : CheckpointBarrierHandler
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(SingleCheckpointBarrierHandler));

    private readonly string _taskName;

    private readonly Controller _context;

    private readonly BarrierAlignmentUtil.DelayableTimer _registerTimer;

    private readonly ISubtaskCheckpointCoordinator? _subtaskCheckpointCoordinator;

    private readonly ICheckpointableInput[] _inputs;

    private readonly bool _alternating;

    private readonly HashSet<InputChannelInfo> _alignedChannels = [];

    /// <summary>The checkpoint id to guarantee that we would trigger only one checkpoint when reading the
    /// same barrier from different channels.</summary>
    private long _currentCheckpointId = -1L;

    /// <summary>The checkpoint barrier of the current pending checkpoint. It is to allow us to access the
    /// checkpoint options when processing <see cref="EndOfPartitionEvent"/>.</summary>
    private CheckpointBarrier? _pendingCheckpointBarrier;

    private int _targetChannelCount;

    private long _lastCancelledOrCompletedCheckpointId = -1L;

    private TaskCompletionSource _allBarriersReceivedFuture = new();

    private IBarrierHandlerState _currentState;

    /// <summary>Cancels the timer of the current checkpoint, or null if there is no timer.</summary>
    private Action? _cancelAlignmentTimer;

    private SingleCheckpointBarrierHandler(
        string taskName,
        ICheckpointableTask toNotifyOnCheckpoint,
        ISubtaskCheckpointCoordinator? subtaskCheckpointCoordinator,
        Clock clock,
        int numOpenChannels,
        IBarrierHandlerState currentState,
        bool alternating,
        BarrierAlignmentUtil.DelayableTimer registerTimer,
        ICheckpointableInput[] inputs,
        bool enableCheckpointAfterTasksFinished)
        : base(toNotifyOnCheckpoint, clock, enableCheckpointAfterTasksFinished)
    {
        _taskName = taskName;
        NumOpenChannels = numOpenChannels;
        _currentState = currentState;
        _alternating = alternating;
        _registerTimer = registerTimer;
        _subtaskCheckpointCoordinator = subtaskCheckpointCoordinator;
        _context = new Controller(this);
        _inputs = inputs;
    }

    [VisibleForTesting]
    internal static SingleCheckpointBarrierHandler CreateUnalignedCheckpointBarrierHandler(
        ISubtaskCheckpointCoordinator checkpointCoordinator,
        string taskName,
        ICheckpointableTask toNotifyOnCheckpoint,
        Clock clock,
        bool enableCheckpointsAfterTasksFinish,
        params ICheckpointableInput[] inputs) =>
        Unaligned(
            taskName,
            toNotifyOnCheckpoint,
            checkpointCoordinator,
            clock,
            inputs.Sum(input => input.GetChannelInfos().Count),
            (_, _) => throw new InvalidOperationException(
                "Strictly unaligned checkpoints should never register any callbacks"),
            enableCheckpointsAfterTasksFinish,
            inputs);

    /// <summary>All checkpoints are unaligned: the first barrier triggers a checkpoint and overtakes the data
    /// before it.</summary>
    public static SingleCheckpointBarrierHandler Unaligned(
        string taskName,
        ICheckpointableTask toNotifyOnCheckpoint,
        ISubtaskCheckpointCoordinator checkpointCoordinator,
        Clock clock,
        int numOpenChannels,
        BarrierAlignmentUtil.DelayableTimer registerTimer,
        bool enableCheckpointAfterTasksFinished,
        params ICheckpointableInput[] inputs) =>
        new(
            taskName,
            toNotifyOnCheckpoint,
            checkpointCoordinator,
            clock,
            numOpenChannels,
            new AlternatingWaitingForFirstBarrierUnaligned(alternating: false, new ChannelState(inputs)),
            alternating: false,
            registerTimer,
            inputs,
            enableCheckpointAfterTasksFinished);

    /// <summary>All checkpoints are aligned: channels are blocked until the barrier has arrived from all of
    /// them.</summary>
    public static SingleCheckpointBarrierHandler Aligned(
        string taskName,
        ICheckpointableTask toNotifyOnCheckpoint,
        Clock clock,
        int numOpenChannels,
        BarrierAlignmentUtil.DelayableTimer registerTimer,
        bool enableCheckpointAfterTasksFinished,
        params ICheckpointableInput[] inputs) =>
        new(
            taskName,
            toNotifyOnCheckpoint,
            subtaskCheckpointCoordinator: null,
            clock,
            numOpenChannels,
            new WaitingForFirstBarrier(inputs),
            alternating: false,
            registerTimer,
            inputs,
            enableCheckpointAfterTasksFinished);

    /// <summary>Checkpoints can be aligned or unaligned. An aligned one becomes unaligned if it takes too
    /// long.</summary>
    public static SingleCheckpointBarrierHandler Alternating(
        string taskName,
        ICheckpointableTask toNotifyOnCheckpoint,
        ISubtaskCheckpointCoordinator checkpointCoordinator,
        Clock clock,
        int numOpenChannels,
        BarrierAlignmentUtil.DelayableTimer registerTimer,
        bool enableCheckpointAfterTasksFinished,
        params ICheckpointableInput[] inputs) =>
        new(
            taskName,
            toNotifyOnCheckpoint,
            checkpointCoordinator,
            clock,
            numOpenChannels,
            new AlternatingWaitingForFirstBarrier(new ChannelState(inputs)),
            alternating: true,
            registerTimer,
            inputs,
            enableCheckpointAfterTasksFinished);

    public override long LatestCheckpointId => _currentCheckpointId;

    protected internal override bool IsCheckpointPending =>
        _currentCheckpointId != _lastCancelledOrCompletedCheckpointId && _currentCheckpointId >= 0;

    [VisibleForTesting]
    internal int NumOpenChannels { get; private set; }

    public override void ProcessBarrier(
        CheckpointBarrier receivedBarrier, InputChannelInfo channelInfo, bool isRpcTriggered)
    {
        long barrierId = receivedBarrier.Id;
        Log.LogDebug(
            "{TaskName}: Received barrier from channel {ChannelInfo} @ {CheckpointId}.",
            _taskName,
            channelInfo,
            barrierId);

        if (IsObsolete(barrierId))
        {
            if (!receivedBarrier.CheckpointOptions.IsUnalignedCheckpoint)
            {
                _inputs[channelInfo.GateIdx].ResumeConsumption(channelInfo);
            }

            return;
        }

        CheckNewCheckpoint(receivedBarrier);
        MarkCheckpointAlignedAndTransformState(
            channelInfo,
            receivedBarrier,
            state => state.BarrierReceived(
                _context, channelInfo, receivedBarrier, markChannelBlocked: !isRpcTriggered));
    }

    /// <summary>Whether the checkpoint is over or older than the current one.</summary>
    private bool IsObsolete(long checkpointId) =>
        _currentCheckpointId > checkpointId
            || (_currentCheckpointId == checkpointId && !IsCheckpointPending);

    private void MarkCheckpointAlignedAndTransformState(
        InputChannelInfo alignedChannel,
        CheckpointBarrier barrier,
        Func<IBarrierHandlerState, IBarrierHandlerState> stateTransformer)
    {
        // PORT NOTE: in Java, the alignment also starts again if the channel ends that has sent the first
        // barrier. This makes the metrics wrong.
        if (_alignedChannels.Add(alignedChannel) && _alignedChannels.Count == 1)
        {
            if (_targetChannelCount == 1)
            {
                MarkAlignmentStartAndEnd(barrier.Id, barrier.Timestamp);
            }
            else
            {
                MarkAlignmentStart(barrier.Id, barrier.Timestamp);
            }
        }

        // we must mark alignment end before calling BarrierReceived on the current state which might trigger
        // a checkpoint with unfinished future for alignment duration
        if (_alignedChannels.Count == _targetChannelCount && _targetChannelCount > 1)
        {
            MarkAlignmentEnd();
        }

        try
        {
            _currentState = stateTransformer(_currentState);
        }
        catch (CheckpointException e)
        {
            AbortInternal(_currentCheckpointId, e);
        }

        if (_alignedChannels.Count == _targetChannelCount)
        {
            _alignedChannels.Clear();
            _lastCancelledOrCompletedCheckpointId = _currentCheckpointId;
            Log.LogDebug(
                "{TaskName}: All the channels are aligned for checkpoint {CheckpointId}.",
                _taskName,
                _currentCheckpointId);
            ResetAlignmentTimer();
            FutureUtils.Complete(_allBarriersReceivedFuture);
        }
    }

    public override void ProcessBarrierAnnouncement(
        CheckpointBarrier announcedBarrier, int sequenceNumber, InputChannelInfo channelInfo)
    {
        CheckNewCheckpoint(announcedBarrier);

        long barrierId = announcedBarrier.Id;
        if (IsObsolete(barrierId))
        {
            Log.LogDebug(
                "{TaskName}: Obsolete announcement of checkpoint {CheckpointId} for channel {ChannelInfo}.",
                _taskName,
                barrierId,
                channelInfo);
            return;
        }

        _currentState = _currentState.AnnouncementReceived(_context, channelInfo, sequenceNumber);
    }

    private void RegisterAlignmentTimer(CheckpointBarrier announcedBarrier) =>
        _cancelAlignmentTimer = _registerTimer(
            () => OnAlignmentTimer(announcedBarrier),
            TimeSpan.FromMilliseconds(BarrierAlignmentUtil.GetTimerDelay(Clock, announcedBarrier)));

    private void OnAlignmentTimer(CheckpointBarrier announcedBarrier)
    {
        long barrierId = announcedBarrier.Id;
        if (_currentCheckpointId != barrierId)
        {
            // The timer was already due when it was cancelled. There may be another timer in the meantime.
            return;
        }

        try
        {
            if (!GetAllBarriersReceivedFuture(barrierId).IsCompleted)
            {
                _currentState = _currentState.AlignedCheckpointTimeout(_context, announcedBarrier);
            }
        }
        catch (CheckpointException e)
        {
            AbortInternal(barrierId, e);
        }

        _cancelAlignmentTimer = null;
    }

    private void CheckNewCheckpoint(CheckpointBarrier barrier)
    {
        long barrierId = barrier.Id;
        if (_currentCheckpointId >= barrierId)
        {
            return; // This barrier is not the first for this checkpoint.
        }

        if (IsCheckpointPending)
        {
            CancelSubsumedCheckpoint(barrierId);
        }

        _currentCheckpointId = barrierId;
        _pendingCheckpointBarrier = barrier;
        _alignedChannels.Clear();
        _targetChannelCount = NumOpenChannels;
        _allBarriersReceivedFuture = new TaskCompletionSource();

        if (_alternating && barrier.CheckpointOptions.IsTimeoutable)
        {
            RegisterAlignmentTimer(barrier);
        }
    }

    public override void ProcessCancellationBarrier(
        CancelCheckpointMarker cancelBarrier, InputChannelInfo channelInfo)
    {
        long cancelledId = cancelBarrier.CheckpointId;
        if (cancelledId > _currentCheckpointId
            || (cancelledId == _currentCheckpointId && _alignedChannels.Count > 0))
        {
            Log.LogDebug("{TaskName}: Received cancellation {CheckpointId}.", _taskName, cancelledId);
            AbortInternal(cancelledId, CheckpointFailureReason.CheckpointDeclinedOnCancellationBarrier);
        }
    }

    private void AbortInternal(long cancelledId, CheckpointFailureReason reason) =>
        AbortInternal(cancelledId, new CheckpointException(reason));

    private void AbortInternal(long cancelledId, CheckpointException exception)
    {
        Log.LogDebug(
            exception, "{TaskName}: Aborting checkpoint {CheckpointId}.", _taskName, _currentCheckpointId);

        // by setting the current checkpoint ID to this checkpoint while keeping the number of barriers at
        // zero means that no checkpoint barrier can start a new alignment
        _currentCheckpointId = Math.Max(cancelledId, _currentCheckpointId);
        _lastCancelledOrCompletedCheckpointId = Math.Max(_lastCancelledOrCompletedCheckpointId, cancelledId);
        _pendingCheckpointBarrier = null;
        _alignedChannels.Clear();
        _targetChannelCount = 0;
        ResetAlignmentTimer();
        _currentState = _currentState.Abort(cancelledId);
        if (cancelledId == _currentCheckpointId)
        {
            ResetAlignment();
        }

        NotifyAbort(cancelledId, exception);
        FutureUtils.CompleteExceptionally(_allBarriersReceivedFuture, exception);

        // The exception has already been reported, so nobody has to look at the future.
        _ = _allBarriersReceivedFuture.Task.Exception;
    }

    private void ResetAlignmentTimer()
    {
        _cancelAlignmentTimer?.Invoke();
        _cancelAlignmentTimer = null;
    }

    public override void ProcessEndOfPartition(InputChannelInfo channelInfo)
    {
        NumOpenChannels--;

        if (!IsCheckpointPending)
        {
            return;
        }

        if (!IsCheckpointAfterTasksFinishedEnabled)
        {
            Log.LogWarning(
                "{TaskName}: Received EndOfPartition(-1) before completing current checkpoint "
                    + "{CheckpointId}. Skipping current checkpoint.",
                _taskName,
                _currentCheckpointId);
            AbortInternal(_currentCheckpointId, CheckpointFailureReason.CheckpointDeclinedInputEndOfStream);
            return;
        }

        MarkCheckpointAlignedAndTransformState(
            channelInfo,
            _pendingCheckpointBarrier
                ?? throw new InvalidOperationException(
                    "pending checkpoint barrier should not be null when there is pending checkpoint."),
            state => state.EndOfPartitionReceived(_context, channelInfo));
    }

    public override void Dispose()
    {
        ResetAlignmentTimer();
        FutureUtils.Cancel(_allBarriersReceivedFuture);
        base.Dispose();
    }

    private void CancelSubsumedCheckpoint(long barrierId)
    {
        Log.LogWarning(
            "{TaskName}: Received checkpoint barrier for checkpoint {NewCheckpointId} before completing "
                + "current checkpoint {CheckpointId}. Skipping current checkpoint.",
            _taskName,
            barrierId,
            _currentCheckpointId);
        AbortInternal(_currentCheckpointId, CheckpointFailureReason.CheckpointDeclinedSubsumed);
    }

    public override Task GetAllBarriersReceivedFuture(long checkpointId)
    {
        if (checkpointId < _currentCheckpointId || NumOpenChannels == 0)
        {
            return Task.CompletedTask;
        }

        if (checkpointId > _currentCheckpointId)
        {
            throw new InvalidOperationException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Checkpoint {checkpointId} has not been started at all"));
        }

        return _allBarriersReceivedFuture.Task;
    }

    public override string ToString() =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"{_taskName}: current checkpoint: {_currentCheckpointId}, current aligned channels: "
                + $"{_alignedChannels.Count}, target channel count: {_targetChannelCount}");

    private sealed class Controller(SingleCheckpointBarrierHandler handler) : IBarrierHandlerState.IController
    {
        public void TriggerGlobalCheckpoint(CheckpointBarrier checkpointBarrier)
        {
            Log.LogDebug(
                "{TaskName}: Triggering checkpoint {CheckpointId} on the barrier announcement at "
                    + "{Timestamp}.",
                handler._taskName,
                checkpointBarrier.Id,
                checkpointBarrier.Timestamp);
            handler.NotifyCheckpoint(checkpointBarrier);
        }

        public bool IsTimedOut(CheckpointBarrier barrier) =>
            barrier.CheckpointOptions.IsTimeoutable
                && barrier.Id <= handler._currentCheckpointId
                && barrier.CheckpointOptions.AlignedCheckpointTimeout
                    < handler.Clock.AbsoluteTimeMillis() - barrier.Timestamp;

        public bool AllBarriersReceived => handler._alignedChannels.Count == handler._targetChannelCount;

        public CheckpointBarrier? PendingCheckpointBarrier => handler._pendingCheckpointBarrier;

        public void InitInputsCheckpoint(CheckpointBarrier checkpointBarrier) =>
            handler._subtaskCheckpointCoordinator!.InitInputsCheckpoint(
                checkpointBarrier.Id, checkpointBarrier.CheckpointOptions);
    }
}
