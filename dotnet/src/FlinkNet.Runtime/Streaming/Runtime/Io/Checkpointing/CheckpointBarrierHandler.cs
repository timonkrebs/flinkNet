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
using FlinkNet.Runtime.JobGraphs.Tasks;
using FlinkNet.Util.Clocks;

namespace FlinkNet.Streaming.Runtime.Io.Checkpointing;

/// <summary>The <see cref="CheckpointBarrierHandler"/> reacts to checkpoint barrier arriving from the input
/// channels. Different implementations may either simply track barriers, or block certain inputs on
/// barriers.</summary>
public abstract class CheckpointBarrierHandler : IDisposable
{
    private const long OutsideOfAlignment = long.MinValue;

    /// <summary>The listener to be notified on complete checkpoints.</summary>
    private readonly ICheckpointableTask _toNotifyOnCheckpoint;

    /// <summary>The time (in nanoseconds) that the latest alignment took.</summary>
    private volatile TaskCompletionSource<long> _latestAlignmentDurationNanos = new();

    /// <summary>The time (in nanoseconds) between creation of the checkpoint's first checkpoint barrier and
    /// receiving it by this task.</summary>
    private long _latestCheckpointStartDelayNanos;

    /// <summary>The timestamp as in <see cref="Clock.RelativeTimeNanos"/> at which the last alignment
    /// started.</summary>
    private long _startOfAlignmentTimestamp = OutsideOfAlignment;

    /// <summary>ID of checkpoint for which alignment was started last.</summary>
    private long _startAlignmentCheckpointId = -1;

    /// <summary>Cumulative counter of bytes processed during alignment. Once we complete alignment, we will
    /// put this value into the <see cref="_latestBytesProcessedDuringAlignment"/>.</summary>
    private long _bytesProcessedDuringAlignment;

    private TaskCompletionSource<long> _latestBytesProcessedDuringAlignment = new();

    /// <param name="toNotifyOnCheckpoint">The task that gets to know when a checkpoint can be taken.</param>
    /// <param name="clock">Measures the alignment.</param>
    /// <param name="enableCheckpointAfterTasksFinished">Whether there are checkpoints after some of the tasks
    /// have finished.</param>
    protected CheckpointBarrierHandler(
        ICheckpointableTask toNotifyOnCheckpoint, Clock clock, bool enableCheckpointAfterTasksFinished)
    {
        ArgumentNullException.ThrowIfNull(toNotifyOnCheckpoint);
        ArgumentNullException.ThrowIfNull(clock);
        _toNotifyOnCheckpoint = toNotifyOnCheckpoint;
        Clock = clock;
        IsCheckpointAfterTasksFinishedEnabled = enableCheckpointAfterTasksFinished;
    }

    internal bool IsCheckpointAfterTasksFinishedEnabled { get; }

    protected Clock Clock { get; }

    public abstract long LatestCheckpointId { get; }

    public long CheckpointStartDelayNanos => Volatile.Read(ref _latestCheckpointStartDelayNanos);

    protected internal abstract bool IsCheckpointPending { get; }

    [VisibleForTesting]
    internal bool IsDuringAlignment => _startOfAlignmentTimestamp != OutsideOfAlignment;

    public virtual void Dispose() => GC.SuppressFinalize(this);

    public abstract void ProcessBarrier(
        CheckpointBarrier receivedBarrier, InputChannelInfo channelInfo, bool isRpcTriggered);

    public abstract void ProcessBarrierAnnouncement(
        CheckpointBarrier announcedBarrier, int sequenceNumber, InputChannelInfo channelInfo);

    public abstract void ProcessCancellationBarrier(
        CancelCheckpointMarker cancelBarrier, InputChannelInfo channelInfo);

    public abstract void ProcessEndOfPartition(InputChannelInfo channelInfo);

    /// <summary>
    /// The time that the latest alignment took, in nanoseconds. During an alignment, it is the time spent so
    /// far.
    ///
    /// <para>This is the value of a metric. Other threads may ask for it, so the start is only read
    /// once.</para>
    /// </summary>
    public long GetAlignmentDurationNanos()
    {
        long startOfAlignment = Volatile.Read(ref _startOfAlignmentTimestamp);
        if (startOfAlignment != OutsideOfAlignment)
        {
            return Clock.RelativeTimeNanos() - startOfAlignment;
        }

        Task<long> latestDuration = _latestAlignmentDurationNanos.Task;
        return latestDuration.IsCompletedSuccessfully ? latestDuration.Result : 0L;
    }

    /// <returns>a future that is completed when the barriers of the checkpoint have arrived from all
    /// channels</returns>
    public virtual Task GetAllBarriersReceivedFuture(long checkpointId) => Task.CompletedTask;

    protected void NotifyCheckpoint(CheckpointBarrier checkpointBarrier)
    {
        var checkpointMetaData = new CheckpointMetaData(checkpointBarrier.Id, checkpointBarrier.Timestamp);
        var checkpointMetrics = new CheckpointMetricsBuilder();
        if (checkpointBarrier.Id == _startAlignmentCheckpointId)
        {
            checkpointMetrics
                .SetAlignmentDurationNanos(_latestAlignmentDurationNanos.Task)
                .SetBytesProcessedDuringAlignment(_latestBytesProcessedDuringAlignment.Task)
                .SetCheckpointStartDelayNanos(_latestCheckpointStartDelayNanos);
        }
        else
        {
            checkpointMetrics
                .SetAlignmentDurationNanos(0L)
                .SetBytesProcessedDuringAlignment(0L)
                .SetCheckpointStartDelayNanos(0);
        }

        _toNotifyOnCheckpoint.TriggerCheckpointOnBarrier(
            checkpointMetaData, checkpointBarrier.CheckpointOptions, checkpointMetrics);
    }

    protected void NotifyAbortOnCancellationBarrier(long checkpointId) =>
        NotifyAbort(
            checkpointId,
            new CheckpointException(CheckpointFailureReason.CheckpointDeclinedOnCancellationBarrier));

    protected void NotifyAbort(long checkpointId, CheckpointException cause) =>
        _toNotifyOnCheckpoint.AbortCheckpointOnBarrier(checkpointId, cause);

    protected void MarkAlignmentStartAndEnd(long checkpointId, long checkpointCreationTimestamp)
    {
        MarkAlignmentStart(checkpointId, checkpointCreationTimestamp);
        MarkAlignmentEnd(0);
    }

    protected void MarkAlignmentStart(long checkpointId, long checkpointCreationTimestamp)
    {
        Volatile.Write(
            ref _latestCheckpointStartDelayNanos,
            1_000_000 * Math.Max(0, Clock.AbsoluteTimeMillis() - checkpointCreationTimestamp));

        ResetAlignment();
        Volatile.Write(ref _startOfAlignmentTimestamp, Clock.RelativeTimeNanos());
        _startAlignmentCheckpointId = checkpointId;
    }

    protected void MarkAlignmentEnd() =>
        MarkAlignmentEnd(Clock.RelativeTimeNanos() - _startOfAlignmentTimestamp);

    protected void MarkAlignmentEnd(long alignmentDuration)
    {
        if (alignmentDuration < 0)
        {
            throw new InvalidOperationException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Alignment time is less than zero({alignmentDuration}). Is the time monotonic?"));
        }

        FutureUtils.Complete(_latestAlignmentDurationNanos, alignmentDuration);
        FutureUtils.Complete(_latestBytesProcessedDuringAlignment, _bytesProcessedDuringAlignment);

        Volatile.Write(ref _startOfAlignmentTimestamp, OutsideOfAlignment);
        _bytesProcessedDuringAlignment = 0;
    }

    protected void ResetAlignment()
    {
        MarkAlignmentEnd(0);
        _latestAlignmentDurationNanos = new TaskCompletionSource<long>();
        _latestBytesProcessedDuringAlignment = new TaskCompletionSource<long>();
    }

    public void AddProcessedBytes(int bytes)
    {
        if (IsDuringAlignment)
        {
            _bytesProcessedDuringAlignment += bytes;
        }
    }
}
