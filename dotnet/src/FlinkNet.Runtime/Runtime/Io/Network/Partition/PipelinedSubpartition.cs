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
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Logger;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Io.Network.Partition;

/// <summary>
/// A pipelined in-memory only subpartition, which can be consumed once.
///
/// <para>Whenever <see cref="ResultSubpartition.Add(BufferConsumer)"/> adds a finished
/// <see cref="BufferConsumer"/> or a second <see cref="BufferConsumer"/> (in which case we will assume the
/// first one finished), we will <see cref="PipelinedSubpartitionView.NotifyDataAvailable">notify</see> a read
/// view created via <see cref="ResultSubpartition.CreateReadView"/> of new data availability. Except by
/// calling <see cref="Flush"/> explicitly, we always only notify when the first finished buffer turns up and
/// then, the reader has to drain the buffers via <see cref="PollBuffer"/> until its return value shows no
/// more buffers being available. This results in a buffer queue which is either empty or has an unfinished
/// <see cref="BufferConsumer"/> left from which the notifications will eventually start again.</para>
///
/// <para>Explicit calls to <see cref="Flush"/> will force this
/// <see cref="PipelinedSubpartitionView.NotifyDataAvailable">notification</see> for any
/// <see cref="BufferConsumer"/> present in the queue.</para>
/// </summary>
public class PipelinedSubpartition : ResultSubpartition, IChannelStateHolder
{
    private const int DefaultPrioritySequenceNumber = -1;

    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(PipelinedSubpartition));

    // ------------------------------------------------------------------------

    /// <summary>Number of exclusive credits per input channel at the downstream tasks.</summary>
    private readonly int _receiverExclusiveBuffersPerChannel;

    /// <summary>The number of non-event buffers currently in this subpartition.</summary>
    private int _buffersInBacklog;

    private volatile PipelinedSubpartitionView? _readView;

    /// <summary>Flag indicating whether the subpartition has been finished.</summary>
    private bool _isFinished;

    private bool _flushRequested;

    /// <summary>Flag indicating whether the subpartition has been released.</summary>
    private volatile bool _isReleased;

    /// <summary>The total number of buffers (both data and event buffers).</summary>
    private long _totalNumberOfBuffers;

    /// <summary>The total number of bytes (both data and event buffers).</summary>
    private long _totalNumberOfBytes;

    /// <summary>Writes in-flight data.</summary>
    private IChannelStateWriter? _channelStateWriter;

    private int _bufferSize;

    /// <summary>The future of the channel state of an unaligned checkpoint.</summary>
    private TaskCompletionSource<IReadOnlyList<IBuffer>>? _channelStateFuture;

    // ------------------------------------------------------------------------

    internal PipelinedSubpartition(
        int index, int receiverExclusiveBuffersPerChannel, int startingBufferSize, ResultPartition parent)
        : base(index, parent)
    {
        if (receiverExclusiveBuffersPerChannel < 0)
        {
            throw new ArgumentException("Buffers per channel must be non-negative.");
        }
        _receiverExclusiveBuffersPerChannel = receiverExclusiveBuffersPerChannel;
        _bufferSize = startingBufferSize;
    }

    /// <summary>All buffers of this subpartition. Access to the buffers is synchronized on this
    /// object.</summary>
    internal PrioritizedDeque<BufferConsumerWithPartialRecordLength> Buffers { get; } = new();

    /// <summary>The read view to consume this subpartition.</summary>
    internal PipelinedSubpartitionView? ReadView
    {
        get => _readView;
        private protected set => _readView = value;
    }

    /// <summary>Whether this subpartition is blocked (e.g. by exactly once checkpoint) and is waiting for
    /// resumption.</summary>
    internal bool IsBlocked { get; private protected set; }

    internal int SequenceNumber { get; private protected set; }

    public override bool IsReleased => _isReleased;

    public virtual bool IsSupportChannelStateRecover => true;

    protected internal override long TotalNumberOfBuffersUnsafe => _totalNumberOfBuffers;

    protected internal override long TotalNumberOfBytesUnsafe => _totalNumberOfBytes;

    /// <summary>For testing only.</summary>
    [VisibleForTesting]
    internal Task<IReadOnlyList<IBuffer>>? ChannelStateFuture => _channelStateFuture?.Task;

    /// <summary>It is the checkpointId corresponding to <see cref="ChannelStateFuture"/>. And it should be
    /// always updated with it.</summary>
    [VisibleForTesting]
    internal long ChannelStateCheckpointId { get; private set; }

    public void SetChannelStateWriter(IChannelStateWriter channelStateWriter)
    {
        ArgumentNullException.ThrowIfNull(channelStateWriter);
        if (_channelStateWriter is not null)
        {
            throw new InvalidOperationException("Already initialized");
        }
        _channelStateWriter = channelStateWriter;
    }

    public override int Add(BufferConsumer bufferConsumer, int partialRecordLength) =>
        Add(bufferConsumer, partialRecordLength, finish: false);

    public override int Finish()
    {
        BufferConsumer eventBufferConsumer =
            EventSerializer.ToBufferConsumer(EndOfPartitionEvent.Instance, hasPriority: false);
        Add(eventBufferConsumer, 0, finish: true);
        Log.LogDebug("{TaskName}: Finished {Subpartition}.", Parent.OwningTaskName, this);
        return eventBufferConsumer.WrittenBytes;
    }

    private int Add(BufferConsumer bufferConsumer, int partialRecordLength, bool finish)
    {
        ArgumentNullException.ThrowIfNull(bufferConsumer);

        bool notifyDataAvailable;
        int prioritySequenceNumber = DefaultPrioritySequenceNumber;
        int newBufferSize;
        using (Synchronized.On(Buffers))
        {
            if (_isFinished || _isReleased)
            {
                bufferConsumer.Dispose();
                return AddBufferErrorCode;
            }

            // Add the bufferConsumer and update the stats
            if (AddBuffer(bufferConsumer, partialRecordLength))
            {
                prioritySequenceNumber = SequenceNumber;
            }
            _totalNumberOfBuffers++;
            if (bufferConsumer.IsBuffer)
            {
                _buffersInBacklog++;
            }
            notifyDataAvailable = finish || ShouldNotifyDataAvailable();

            _isFinished |= finish;
            newBufferSize = _bufferSize;
        }

        NotifyPriorityEvent(prioritySequenceNumber);
        if (notifyDataAvailable)
        {
            _readView?.NotifyDataAvailable();
        }

        return newBufferSize;
    }

    /// <summary>Adds a buffer. The caller holds the lock.</summary>
    private bool AddBuffer(BufferConsumer bufferConsumer, int partialRecordLength)
    {
        if (bufferConsumer.DataType.HasPriority())
        {
            return ProcessPriorityBuffer(bufferConsumer, partialRecordLength);
        }
        if (bufferConsumer.DataType == BufferDataType.TimeoutableAlignedCheckpointBarrier)
        {
            ProcessTimeoutableCheckpointBarrier(bufferConsumer);
        }
        Buffers.Add(new BufferConsumerWithPartialRecordLength(bufferConsumer, partialRecordLength));
        return false;
    }

    private bool ProcessPriorityBuffer(BufferConsumer bufferConsumer, int partialRecordLength)
    {
        Buffers.AddPriorityElement(
            new BufferConsumerWithPartialRecordLength(bufferConsumer, partialRecordLength));
        int numPriorityElements = Buffers.NumPriorityElements;

        CheckpointBarrier? barrier = ParseCheckpointBarrier(bufferConsumer);
        if (barrier is not null)
        {
            if (!barrier.CheckpointOptions.IsUnalignedCheckpoint)
            {
                throw new InvalidOperationException("Only unaligned checkpoints should be priority events");
            }
            var inflightBuffers = new List<IBuffer>();
            foreach (BufferConsumerWithPartialRecordLength element in Buffers.Skip(numPriorityElements))
            {
                AddCopyOfData(element.BufferConsumer, inflightBuffers);
            }
            if (inflightBuffers.Count > 0)
            {
                _channelStateWriter!.AddOutputData(
                    barrier.Id,
                    SubpartitionInfo,
                    IChannelStateWriter.SequenceNumberUnknown,
                    [.. inflightBuffers]);
            }
        }
        return NeedNotifyPriorityEvent();
    }

    private static void AddCopyOfData(BufferConsumer bufferConsumer, List<IBuffer> buffers)
    {
        if (bufferConsumer.IsBuffer)
        {
            using BufferConsumer copy = bufferConsumer.Copy();
            buffers.Add(copy.Build());
        }
    }

    /// <summary>It is just called after a priority event was added.</summary>
    private bool NeedNotifyPriorityEvent() =>
        // Priority events (e.g. unaligned checkpoint barriers) must notify downstream even
        // when the subpartition is blocked.
        //
        // During recovery, once the upstream output channel state is fully restored, a
        // recovery completion event (EndOfOutputChannelStateEvent) is emitted. This event
        // blocks the subpartition to prevent the upstream from sending new data while the
        // downstream is still consuming recovered buffers. The subpartition remains blocked
        // until the downstream finishes consuming all recovered buffers from every channel
        // and calls ResumeConsumption() to unblock.
        //
        // If a checkpoint is triggered while the downstream is still consuming recovered
        // buffers, the upstream receives an unaligned checkpoint barrier and adds it to this
        // blocked subpartition. The barrier must still be delivered to the downstream
        // immediately, otherwise the checkpoint will hang until it times out.
        Buffers.NumPriorityElements == 1;

    private void ProcessTimeoutableCheckpointBarrier(BufferConsumer bufferConsumer)
    {
        CheckpointBarrier barrier = ParseAndCheckTimeoutableCheckpointBarrier(bufferConsumer);
        _channelStateWriter!.AddOutputDataFuture(
            barrier.Id,
            SubpartitionInfo,
            IChannelStateWriter.SequenceNumberUnknown,
            CreateChannelStateFuture(barrier.Id));
    }

    private Task<IReadOnlyList<IBuffer>> CreateChannelStateFuture(long checkpointId)
    {
        FailChannelStateFuture(
            () => new InvalidOperationException(
                $"{this} has uncompleted channelStateFuture of checkpointId={ChannelStateCheckpointId}, but "
                    + $"it received a new timeoutable checkpoint barrier of checkpointId={checkpointId}, it "
                    + "maybe a bug due to currently not supported concurrent unaligned checkpoint."));
        // The future is completed while holding the lock, so nothing else may run in this moment.
        _channelStateFuture = new TaskCompletionSource<IReadOnlyList<IBuffer>>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        ChannelStateCheckpointId = checkpointId;
        return _channelStateFuture.Task;
    }

    private void CompleteChannelStateFuture(IReadOnlyList<IBuffer> channelResult)
    {
        FutureUtils.Complete(_channelStateFuture!, channelResult);
        _channelStateFuture = null;
    }

    private void FailChannelStateFuture(Func<Exception> cause)
    {
        if (_channelStateFuture is not null)
        {
            FutureUtils.CompleteExceptionally(_channelStateFuture, cause());
            _channelStateFuture = null;
        }
    }

    private bool IsChannelStateFutureAvailable(long checkpointId) =>
        _channelStateFuture is not null && ChannelStateCheckpointId == checkpointId;

    private static CheckpointBarrier ParseAndCheckTimeoutableCheckpointBarrier(BufferConsumer bufferConsumer)
    {
        CheckpointBarrier barrier = ParseCheckpointBarrier(bufferConsumer)
            ?? throw new ArgumentException("Parse the timeoutable Checkpoint Barrier failed.");
        if (!barrier.CheckpointOptions.IsTimeoutable
            || bufferConsumer.DataType != BufferDataType.TimeoutableAlignedCheckpointBarrier)
        {
            throw new InvalidOperationException("The checkpoint barrier is not timeoutable.");
        }
        return barrier;
    }

    public override void AlignedBarrierTimeout(long checkpointId)
    {
        int prioritySequenceNumber = DefaultPrioritySequenceNumber;
        using (Synchronized.On(Buffers))
        {
            // The checkpoint barrier has sent to downstream, so nothing to do.
            if (!IsChannelStateFutureAvailable(checkpointId))
            {
                return;
            }

            // 1. find inflightBuffers and timeout the aligned barrier to unaligned barrier
            var inflightBuffers = new List<IBuffer>();
            try
            {
                if (FindInflightBuffersAndMakeBarrierToPriority(checkpointId, inflightBuffers))
                {
                    prioritySequenceNumber = SequenceNumber;
                }
            }
            catch (IOException e)
            {
                inflightBuffers.ForEach(buffer => buffer.RecycleBuffer());
                FailChannelStateFuture(() => e);
                throw;
            }

            // 2. complete the channelStateFuture
            CompleteChannelStateFuture(inflightBuffers);
        }

        // 3. notify downstream read barrier, it must be called outside the lock to avoid the deadlock.
        NotifyPriorityEvent(prioritySequenceNumber);
    }

    public override void AbortCheckpoint(long checkpointId, CheckpointException cause)
    {
        using (Synchronized.On(Buffers))
        {
            if (IsChannelStateFutureAvailable(checkpointId))
            {
                FailChannelStateFuture(() => cause);
            }
        }
    }

    private bool FindInflightBuffersAndMakeBarrierToPriority(long checkpointId, List<IBuffer> inflightBuffers)
    {
        // 1. record the buffers before barrier as inflightBuffers
        BufferConsumerWithPartialRecordLength? element = null;
        CheckpointBarrier? barrier = null;
        foreach (BufferConsumerWithPartialRecordLength next in Buffers.Skip(Buffers.NumPriorityElements))
        {
            if (next.BufferConsumer.DataType == BufferDataType.TimeoutableAlignedCheckpointBarrier)
            {
                barrier = ParseAndCheckTimeoutableCheckpointBarrier(next.BufferConsumer);
                // It may be an aborted barrier
                if (barrier.Id != checkpointId)
                {
                    continue;
                }
                element = next;
                break;
            }
            AddCopyOfData(next.BufferConsumer, inflightBuffers);
        }

        // 2. Make the barrier to be priority
        if (element is null)
        {
            throw new InvalidOperationException(
                $"The checkpoint barrier={checkpointId} don't find in {this}.");
        }
        Buffers.GetAndRemove(other => other == element);
        element.BufferConsumer.Dispose();
        Buffers.AddPriorityElement(
            new BufferConsumerWithPartialRecordLength(
                EventSerializer.ToBufferConsumer(barrier!.AsUnaligned(), hasPriority: true), 0));

        return NeedNotifyPriorityEvent();
    }

    private static CheckpointBarrier? ParseCheckpointBarrier(BufferConsumer bufferConsumer)
    {
        using BufferConsumer copy = bufferConsumer.Copy();
        IBuffer buffer = copy.Build();
        try
        {
            return EventSerializer.FromBuffer(buffer) as CheckpointBarrier;
        }
        catch (IOException e)
        {
            throw new InvalidOperationException("Should always be able to deserialize in-memory event", e);
        }
        finally
        {
            buffer.RecycleBuffer();
        }
    }

    public override void Release()
    {
        // view reference accessible outside the lock, but assigned inside the locked scope
        PipelinedSubpartitionView? view;

        using (Synchronized.On(Buffers))
        {
            if (_isReleased)
            {
                return;
            }

            // Release all available buffers
            foreach (BufferConsumerWithPartialRecordLength buffer in Buffers)
            {
                buffer.BufferConsumer.Dispose();
            }
            Buffers.Clear();

            FailChannelStateFuture(
                () => new InvalidOperationException("The PipelinedSubpartition is released"));

            view = _readView;
            _readView = null;

            // Make sure that no further buffers are added to the subpartition
            _isReleased = true;
        }

        Log.LogDebug("{TaskName}: Released {Subpartition}.", Parent.OwningTaskName, this);

        view?.ReleaseAllResources();
    }

    internal BufferAndBacklog? PollBuffer()
    {
        using (Synchronized.On(Buffers))
        {
            // When blocked (e.g. by the recovery completion event), only allow priority buffers
            // (e.g. unaligned checkpoint barriers) to be polled. Regular buffers remain blocked
            // until ResumeConsumption() is called. See NeedNotifyPriorityEvent() for details.
            if (IsBlocked && Buffers.NumPriorityElements == 0)
            {
                return null;
            }

            IBuffer? buffer = null;

            if (Buffers.IsEmpty)
            {
                _flushRequested = false;
            }

            while (Buffers.Peek() is { } bufferConsumerWithPartialRecordLength)
            {
                BufferConsumer bufferConsumer = bufferConsumerWithPartialRecordLength.BufferConsumer;
                if (bufferConsumer.DataType == BufferDataType.TimeoutableAlignedCheckpointBarrier)
                {
                    CompleteTimeoutableCheckpointBarrier(bufferConsumer);
                }
                buffer = BuildSliceBuffer(bufferConsumerWithPartialRecordLength);

                if (!bufferConsumer.IsFinished && Buffers.Count != 1)
                {
                    throw new InvalidOperationException(
                        "When there are multiple buffers, an unfinished bufferConsumer can not be at the "
                            + "head of the buffers queue.");
                }

                if (Buffers.Count == 1)
                {
                    // turn off flushRequested flag if we drained all the available data
                    _flushRequested = false;
                }

                if (bufferConsumer.IsFinished)
                {
                    Buffers.Poll()!.BufferConsumer.Dispose();
                    if (bufferConsumer.IsBuffer)
                    {
                        _buffersInBacklog--;
                    }
                }

                // if we have an empty finished buffer and the exclusive credit is 0, we just return
                // the empty buffer so that the downstream task can release the allocated credit for
                // this empty buffer, this happens in two main scenarios currently:
                // 1. all data of a buffer builder has been read and after that the buffer builder
                // is finished
                // 2. in approximate recovery mode, a partial record takes a whole buffer builder
                if (_receiverExclusiveBuffersPerChannel == 0 && bufferConsumer.IsFinished)
                {
                    break;
                }

                if (buffer.ReadableBytes > 0)
                {
                    break;
                }
                buffer.RecycleBuffer();
                buffer = null;
                if (!bufferConsumer.IsFinished)
                {
                    break;
                }
            }

            if (buffer is null)
            {
                return null;
            }

            if (buffer.DataType.IsBlockingUpstream())
            {
                IsBlocked = true;
            }

            _totalNumberOfBytes += buffer.Size;
            // Do not report last remaining buffer on buffers as available to read (assuming it's
            // unfinished). It will be reported for reading either on flush or when the number of
            // buffers in the queue will be 2 or more.
            NetworkActionsLogger.TraceOutput(
                "PipelinedSubpartition#PollBuffer", buffer, Parent.OwningTaskName, SubpartitionInfo);
            return new BufferAndBacklog(
                buffer,
                GetBuffersInBacklogUnsafe(),
                IsDataAvailableUnsafe() ? GetNextBufferTypeUnsafe() : BufferDataType.None,
                SequenceNumber++);
        }
    }

    private void CompleteTimeoutableCheckpointBarrier(BufferConsumer bufferConsumer)
    {
        CheckpointBarrier barrier = ParseAndCheckTimeoutableCheckpointBarrier(bufferConsumer);
        if (!IsChannelStateFutureAvailable(barrier.Id))
        {
            // It happens on a previously aborted checkpoint.
            return;
        }
        CompleteChannelStateFuture([]);
    }

    internal void ResumeConsumption()
    {
        using (Synchronized.On(Buffers))
        {
            if (!IsBlocked)
            {
                throw new InvalidOperationException("Should be blocked by checkpoint.");
            }

            IsBlocked = false;
        }
    }

    public void AcknowledgeAllDataProcessed() => Parent.OnSubpartitionAllDataProcessed(SubpartitionIndex);

    public override PipelinedSubpartitionView CreateReadView(IBufferAvailabilityListener availabilityListener)
    {
        using (Synchronized.On(Buffers))
        {
            CheckNotReleased();
            if (_readView is not null)
            {
                throw new InvalidOperationException(
                    $"Subpartition {SubpartitionIndex} of {Parent.PartitionId} is being (or already has "
                        + "been) consumed, but pipelined subpartitions can only be consumed once.");
            }

            LogCreationOfReadView();

            var readView = new PipelinedSubpartitionView(this, availabilityListener);
            _readView = readView;
            return readView;
        }
    }

    private protected void CheckNotReleased()
    {
        if (_isReleased)
        {
            throw new InvalidOperationException("The subpartition is released.");
        }
    }

    private protected void LogCreationOfReadView() =>
        Log.LogDebug(
            "{TaskName}: Creating read view for subpartition {Subpartition} of partition {Partition}.",
            Parent.OwningTaskName,
            SubpartitionIndex,
            Parent.PartitionId);

    public AvailabilityWithBacklog GetAvailabilityAndBacklog(bool isCreditAvailable)
    {
        using (Synchronized.On(Buffers))
        {
            bool isAvailable = isCreditAvailable
                ? IsDataAvailableUnsafe()
                : GetNextBufferTypeUnsafe().IsEvent();
            return new AvailabilityWithBacklog(isAvailable, GetBuffersInBacklogUnsafe());
        }
    }

    private bool IsDataAvailableUnsafe() =>
        !IsBlocked && (_flushRequested || GetNumberOfFinishedBuffers() > 0);

    private BufferDataType GetNextBufferTypeUnsafe() =>
        Buffers.Peek()?.BufferConsumer.DataType ?? BufferDataType.None;

    // ------------------------------------------------------------------------

    public override int GetNumberOfQueuedBuffers()
    {
        using (Synchronized.On(Buffers))
        {
            return Buffers.Count;
        }
    }

    public override void SetBufferSize(int desirableNewBufferSize)
    {
        if (desirableNewBufferSize < 0)
        {
            throw new ArgumentException("New buffer size can not be less than zero");
        }
        using (Synchronized.On(Buffers))
        {
            _bufferSize = desirableNewBufferSize;
        }
    }

    // ------------------------------------------------------------------------

    public override string ToString()
    {
        long numBuffers;
        long numBytes;
        bool finished;
        bool hasReadView;

        using (Synchronized.On(Buffers))
        {
            numBuffers = _totalNumberOfBuffers;
            numBytes = _totalNumberOfBytes;
            finished = _isFinished;
            hasReadView = _readView is not null;
        }

        return string.Create(
            CultureInfo.InvariantCulture,
            $"{GetType().Name}#{SubpartitionIndex} [number of buffers: {numBuffers} ({numBytes} bytes), "
                + $"number of buffers in backlog: {GetBuffersInBacklogUnsafe()}, finished? "
                + $"{ToText(finished)}, read view? {ToText(hasReadView)}]");

        static string ToText(bool value) => value ? "true" : "false";
    }

    public override int UnsynchronizedGetNumberOfQueuedBuffers() => Buffers.Count;

    public override void Flush()
    {
        bool notifyDataAvailable;
        using (Synchronized.On(Buffers))
        {
            if (Buffers.IsEmpty || _flushRequested)
            {
                return;
            }
            // if there is more than 1 buffer, we already notified the reader
            // (at the latest when adding the second buffer)
            bool isDataAvailableInUnfinishedBuffer =
                Buffers.Count == 1 && Buffers.Peek()!.BufferConsumer.IsDataAvailable;
            notifyDataAvailable = !IsBlocked && isDataAvailableInUnfinishedBuffer;
            _flushRequested = Buffers.Count > 1 || isDataAvailableInUnfinishedBuffer;
        }
        if (notifyDataAvailable)
        {
            _readView?.NotifyDataAvailable();
        }
    }

    internal Exception? GetFailureCause() => Parent.FailureCause;

    public override int GetBuffersInBacklogUnsafe()
    {
        if (IsBlocked || Buffers.IsEmpty)
        {
            return 0;
        }

        if (_flushRequested || _isFinished || Buffers.PeekLast()?.BufferConsumer.IsBuffer != true)
        {
            return _buffersInBacklog;
        }
        return Math.Max(_buffersInBacklog - 1, 0);
    }

    private bool ShouldNotifyDataAvailable() =>
        // Notify only when we added first finished buffer.
        _readView is not null && !_flushRequested && !IsBlocked && GetNumberOfFinishedBuffers() == 1;

    private void NotifyPriorityEvent(int prioritySequenceNumber)
    {
        if (prioritySequenceNumber != DefaultPrioritySequenceNumber)
        {
            _readView?.NotifyPriorityEvent(prioritySequenceNumber);
        }
    }

    private int GetNumberOfFinishedBuffers()
    {
        // NOTE: IsFinished is not guaranteed to provide the most up-to-date state here
        // worst-case: a single finished buffer sits around until the next Flush() call
        // (but we do not offer stronger guarantees anyway)
        int numBuffers = Buffers.Count;
        if (numBuffers == 1 && Buffers.PeekLast()!.BufferConsumer.IsFinished)
        {
            return 1;
        }

        // We assume that only last buffer is not finished.
        return Math.Max(0, numBuffers - 1);
    }

    private protected virtual IBuffer BuildSliceBuffer(BufferConsumerWithPartialRecordLength buffer) =>
        buffer.Build();

    /// <summary>For testing only.</summary>
    [VisibleForTesting]
    internal BufferConsumerWithPartialRecordLength? GetNextBuffer() => Buffers.Poll();
}
