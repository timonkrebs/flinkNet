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
using System.Runtime.ExceptionServices;
using FlinkNet.Metrics;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Buffers;

namespace FlinkNet.Runtime.Io.Network.Partition.Consumer;

/// <summary>
/// An input channel consumes a single <see cref="IResultSubpartitionView"/>.
///
/// <para>For each channel, the consumption life cycle is as follows:</para>
///
/// <list type="number">
///   <item><see cref="RequestSubpartitions"/></item>
///   <item><see cref="GetNextBuffer"/></item>
///   <item><see cref="ReleaseAllResources"/></item>
/// </list>
/// </summary>
public abstract class InputChannel
{
    /// <summary>The index of the subpartition if <see cref="ConsumedSubpartitionIndexSet"/> contains only one
    /// subpartition, or -1.</summary>
    private readonly int _subpartitionId;

    /// <summary>The error that another thread has reported.</summary>
    private Exception? _cause;

    protected InputChannel(
        SingleInputGate inputGate,
        int channelIndex,
        ResultPartitionID partitionId,
        ResultSubpartitionIndexSet consumedSubpartitionIndexSet,
        int initialBackoff,
        int maxBackoff,
        ICounter numBytesIn,
        ICounter numBuffersIn)
    {
        ArgumentNullException.ThrowIfNull(inputGate);
        ArgumentNullException.ThrowIfNull(partitionId);
        if (initialBackoff < 0 || initialBackoff > maxBackoff)
        {
            throw new ArgumentException(
                $"The initial backoff must be between 0 and the maximum of {maxBackoff}, "
                    + $"but is {initialBackoff}.");
        }

        InputGate = inputGate;
        ChannelInfo = new InputChannelInfo(inputGate.GateIndex, channelIndex);
        PartitionId = partitionId;
        ConsumedSubpartitionIndexSet = consumedSubpartitionIndexSet;
        _subpartitionId =
            consumedSubpartitionIndexSet.Size > 1 ? -1 : consumedSubpartitionIndexSet.StartIndex;
        InitialBackoff = initialBackoff;
        MaxBackoff = maxBackoff;
        NumBytesIn = numBytesIn;
        NumBuffersIn = numBuffersIn;
    }

    // ------------------------------------------------------------------------
    // Properties
    // ------------------------------------------------------------------------

    /// <summary>The index of this channel within its <see cref="SingleInputGate"/>.</summary>
    public int ChannelIndex => ChannelInfo.InputChannelIdx;

    /// <summary>The info of this channel, which uniquely identifies the channel in respect to its operator
    /// instance.</summary>
    public InputChannelInfo ChannelInfo { get; }

    /// <summary>The parent partition of the subpartitions consumed by this channel.</summary>
    public ResultPartitionID PartitionId { get; }

    /// <summary>The indexes of the subpartitions consumed by this channel.</summary>
    public ResultSubpartitionIndexSet ConsumedSubpartitionIndexSet { get; }

    protected internal SingleInputGate InputGate { get; }

    /// <summary>The initial backoff (in ms).</summary>
    protected int InitialBackoff { get; }

    /// <summary>The maximum backoff (in ms).</summary>
    protected int MaxBackoff { get; }

    /// <summary>The current backoff in ms.</summary>
    protected internal int CurrentBackoff { get; private set; }

    protected ICounter NumBytesIn { get; }

    protected ICounter NumBuffersIn { get; }

    /// <summary>After sending a <see cref="CheckpointBarrier"/> of exactly-once mode, the upstream will be
    /// blocked and become unavailable. This method tries to unblock the corresponding upstream and resume
    /// data consumption.</summary>
    public abstract void ResumeConsumption();

    /// <summary>When received <see cref="EndOfData"/> from one channel, it need to acknowledge after this
    /// event get processed.</summary>
    public abstract void AcknowledgeAllRecordsProcessed();

    /// <summary>
    /// Notifies the owning <see cref="SingleInputGate"/> that this channel became non-empty.
    ///
    /// <para>This is guaranteed to be called only when a Buffer was added to a previously empty input
    /// channel. The notion of empty is atomically consistent with the flag
    /// <see cref="BufferAndAvailability.MoreAvailable"/> when polling the next buffer from this
    /// channel.</para>
    ///
    /// <para><b>Note:</b> When the input channel observes an exception, this method is called regardless of
    /// whether the channel was empty before. That ensures that the parent InputGate will always be notified
    /// about the exception.</para>
    /// </summary>
    protected void NotifyChannelNonEmpty() => InputGate.NotifyChannelNonEmpty(this);

    public virtual void NotifyPriorityEvent(int priorityBufferNumber) =>
        InputGate.NotifyPriorityEvent(this, priorityBufferNumber);

    protected internal virtual void NotifyBufferAvailable(int numAvailableBuffers)
    {
    }

    // ------------------------------------------------------------------------
    // Consume
    // ------------------------------------------------------------------------

    /// <summary>Requests the subpartitions specified by <see cref="PartitionId"/> and
    /// <see cref="ConsumedSubpartitionIndexSet"/>.</summary>
    internal abstract void RequestSubpartitions();

    /// <summary>Returns the index of the subpartition where the next buffer locates, or -1 if there is no
    /// buffer available and the subpartition to be consumed is not determined.</summary>
    public int PeekNextBufferSubpartitionId() =>
        _subpartitionId >= 0 ? _subpartitionId : PeekNextBufferSubpartitionIdInternal();

    /// <inheritdoc cref="PeekNextBufferSubpartitionId"/>
    protected abstract int PeekNextBufferSubpartitionIdInternal();

    /// <summary>Returns the next buffer from the consumed subpartitions or null if there is no data to
    /// return.</summary>
    public abstract BufferAndAvailability? GetNextBuffer();

    /// <summary>Called by task thread when checkpointing is started (e.g., any input channel received
    /// barrier).</summary>
    /// <exception cref="CheckpointException">if the checkpoint cannot be started</exception>
    public virtual void CheckpointStarted(CheckpointBarrier barrier)
    {
    }

    /// <summary>Called by task thread on cancel/complete to clean-up temporary data.</summary>
    public virtual void CheckpointStopped(long checkpointId)
    {
    }

    public virtual void ConvertToPriorityEvent(int sequenceNumber)
    {
    }

    // ------------------------------------------------------------------------
    // Task events
    // ------------------------------------------------------------------------

    /// <summary>
    /// Sends a <see cref="TaskEvent"/> back to the task producing the consumed result partition.
    ///
    /// <para><b>Important</b>: The producing task has to be running to receive backwards events. This means
    /// that the result type needs to be pipelined and the task logic has to ensure that the producer will
    /// wait for all backwards events. Otherwise, this will lead to an Exception at runtime.</para>
    /// </summary>
    internal abstract void SendTaskEvent(TaskEvent @event);

    // ------------------------------------------------------------------------
    // Life cycle
    // ------------------------------------------------------------------------

    internal virtual void Setup()
    {
    }

    internal abstract bool IsReleased { get; }

    /// <summary>Releases all resources of the channel.</summary>
    internal abstract void ReleaseAllResources();

    internal abstract void AnnounceBufferSize(int newBufferSize);

    internal abstract int GetBuffersInUseCount();

    // ------------------------------------------------------------------------
    // Error notification
    // ------------------------------------------------------------------------

    /// <summary>
    /// Checks for an error and rethrows it if one was reported.
    ///
    /// <para>Note: Any <see cref="PartitionException"/> instances should not be transformed and make sure
    /// they are always visible in task failure cause.</para>
    /// </summary>
    protected internal void CheckError()
    {
        Exception? cause = Volatile.Read(ref _cause);
        if (cause is null)
        {
            return;
        }

        if (cause is CancelTaskException or IOException)
        {
            ExceptionDispatchInfo.Throw(cause);
        }
        throw new IOException(cause.Message, cause);
    }

    /// <summary>Atomically sets an error for this channel and notifies the input gate about available data to
    /// trigger querying this channel by the task thread.</summary>
    protected internal void SetError(Exception cause)
    {
        ArgumentNullException.ThrowIfNull(cause);
        if (Interlocked.CompareExchange(ref _cause, cause, null) is null)
        {
            // Notify the input gate.
            NotifyChannelNonEmpty();
        }
    }

    /// <summary>Whether this input channel has encountered error.</summary>
    public bool HasError => Volatile.Read(ref _cause) is not null;

    // ------------------------------------------------------------------------
    // Partition request exponential backoff
    // ------------------------------------------------------------------------

    /// <summary>Increases the current backoff and returns whether the operation was successful.</summary>
    /// <returns><c>true</c>, iff the operation was successful. Otherwise, <c>false</c>.</returns>
    protected internal bool IncreaseBackoff()
    {
        // Backoff is disabled
        if (InitialBackoff == 0)
        {
            return false;
        }

        if (CurrentBackoff == 0)
        {
            // This is the first time backing off
            CurrentBackoff = InitialBackoff;

            return true;
        }

        // Continue backing off
        if (CurrentBackoff < MaxBackoff)
        {
            CurrentBackoff = (int)Math.Min(CurrentBackoff * 2L, MaxBackoff);

            return true;
        }

        // Reached maximum backoff
        return false;
    }

    // ------------------------------------------------------------------------
    // Metric related method
    // ------------------------------------------------------------------------

    public virtual int UnsynchronizedGetNumberOfQueuedBuffers() => 0;

    public virtual long UnsynchronizedGetSizeOfQueuedBuffers() => 0;
}

/// <summary>A combination of a <see cref="IBuffer"/> and a flag indicating availability of further buffers,
/// and the backlog length indicating how many non-event buffers are available in the subpartitions.</summary>
public sealed class BufferAndAvailability(
    IBuffer buffer, BufferDataType nextDataType, int buffersInBacklog, int sequenceNumber)
{
    public IBuffer Buffer { get; } = buffer ?? throw new ArgumentNullException(nameof(buffer));

    public bool MoreAvailable => nextDataType != BufferDataType.None;

    public bool MorePriorityEvents => nextDataType.HasPriority();

    public int BuffersInBacklog { get; } = buffersInBacklog;

    public bool HasPriority => Buffer.DataType.HasPriority();

    public int SequenceNumber { get; } = sequenceNumber;

    public override string ToString() =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"BufferAndAvailability{{buffer={Buffer}, nextDataType={nextDataType}, "
                + $"buffersInBacklog={BuffersInBacklog}, sequenceNumber={SequenceNumber}}}");
}
