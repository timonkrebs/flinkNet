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
using FlinkNet.Runtime.Io.Network.Buffers;

namespace FlinkNet.Runtime.Io.Network.Partition;

/// <summary>A single subpartition of a <see cref="ResultPartition"/> instance.</summary>
public abstract class ResultSubpartition
{
    /// <summary>The error code when adding a buffer fails.</summary>
    public const int AddBufferErrorCode = -1;

    protected ResultSubpartition(int index, ResultPartition parent)
    {
        Parent = parent;
        SubpartitionInfo = new ResultSubpartitionInfo(parent.PartitionIndex, index);
    }

    /// <summary>The info of the subpartition to identify it globally within a task.</summary>
    public ResultSubpartitionInfo SubpartitionInfo { get; }

    public int SubpartitionIndex => SubpartitionInfo.SubPartitionIdx;

    /// <summary>The parent partition this subpartition belongs to.</summary>
    protected internal ResultPartition Parent { get; }

    /// <summary>Gets the total numbers of buffers (data buffers plus events).</summary>
    protected internal abstract long TotalNumberOfBuffersUnsafe { get; }

    protected internal abstract long TotalNumberOfBytesUnsafe { get; }

    public abstract bool IsReleased { get; }

    /// <summary>Notifies the parent partition about a consumed
    /// <see cref="IResultSubpartitionView"/>.</summary>
    protected internal void OnConsumedSubpartition() => Parent.OnConsumedSubpartition(SubpartitionIndex);

    public abstract void AlignedBarrierTimeout(long checkpointId);

    public abstract void AbortCheckpoint(long checkpointId, CheckpointException cause);

    [VisibleForTesting]
    public int Add(BufferConsumer bufferConsumer) => Add(bufferConsumer, 0);

    /// <summary>
    /// Adds the given buffer.
    ///
    /// <para>The request may be executed synchronously, or asynchronously, depending on the
    /// implementation.</para>
    ///
    /// <para><b>IMPORTANT:</b> Before adding new <see cref="BufferConsumer"/> previously added must be in
    /// finished state. Because of the performance reasons, this is only enforced during the data reading.
    /// Priority events can be added while the previous buffer consumer is still open, in which case the open
    /// buffer consumer is overtaken.</para>
    /// </summary>
    /// <param name="bufferConsumer">the buffer to add (transferring ownership to this writer)</param>
    /// <param name="partialRecordLength">the length of bytes to skip in order to start with a complete
    /// record, from position index 0 of the underlying memory segment.</param>
    /// <returns>the preferable buffer size for this subpartition or <see cref="AddBufferErrorCode"/> if the
    /// add operation fails.</returns>
    public abstract int Add(BufferConsumer bufferConsumer, int partialRecordLength);

    public abstract void Flush();

    /// <summary>Writing of data is finished.</summary>
    /// <returns>the size of data written for this subpartition inside of finish.</returns>
    public abstract int Finish();

    public abstract void Release();

    public abstract IResultSubpartitionView CreateReadView(IBufferAvailabilityListener availabilityListener);

    /// <summary>Gets the number of non-event buffers in this subpartition.</summary>
    public abstract int GetBuffersInBacklogUnsafe();

    /// <summary>Makes a best effort to get the current size of the queue. This method must not acquire locks
    /// or interfere with the task and network threads in any way.</summary>
    public abstract int UnsynchronizedGetNumberOfQueuedBuffers();

    /// <summary>Get the current size of the queue.</summary>
    public abstract int GetNumberOfQueuedBuffers();

    /// <summary>Sets the size that new buffers of this subpartition should have.</summary>
    public abstract void SetBufferSize(int desirableNewBufferSize);
}

/// <summary>A combination of a <see cref="IBuffer"/> and the backlog length indicating how many non-event
/// buffers are available in the subpartition.</summary>
public sealed class BufferAndBacklog(
    IBuffer buffer, int buffersInBacklog, BufferDataType nextDataType, int sequenceNumber)
{
    public IBuffer Buffer { get; } = buffer ?? throw new ArgumentNullException(nameof(buffer));

    public int BuffersInBacklog { get; } = buffersInBacklog;

    public BufferDataType NextDataType { get; } = nextDataType;

    public int SequenceNumber { get; } = sequenceNumber;

    public bool IsDataAvailable => NextDataType != BufferDataType.None;

    public bool IsEventAvailable => NextDataType.IsEvent();
}
