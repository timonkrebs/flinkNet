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
using FlinkNet.Metrics;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Metrics;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.Metrics.Groups;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Io.Network.Partition;

/// <summary>
/// A result partition for data produced by a single task.
///
/// <para>This class is the runtime part of a logical <c>IntermediateResultPartition</c>. Essentially, a
/// result partition is a collection of <see cref="IBuffer"/> instances. The buffers are organized in one or
/// more <see cref="ResultSubpartition"/> instances or in a joint structure which further partition the data
/// depending on the number of consuming tasks and the data <c>DistributionPattern</c>.</para>
///
/// <para>Tasks, which consume a result partition have to request one of its subpartitions. The request
/// happens either remotely (see <c>RemoteInputChannel</c>) or locally (see
/// <see cref="LocalInputChannel"/>).</para>
///
/// <para>The life-cycle of each result partition has three (possibly overlapping) phases: produce, consume
/// and release.</para>
///
/// <para>PORT NOTE: Java also passes a <c>BufferCompressor</c>. It is only used by partitions in files, which
/// are not ported yet.</para>
/// </summary>
public abstract class ResultPartition : IResultPartitionWriter
{
    private protected static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(ResultPartition));

    private readonly Func<IBufferPool> _bufferPoolFactory;

    // - Runtime state --------------------------------------------------------

    private int _isReleased;

    private IBufferPool? _bufferPool;

    private volatile Exception? _cause;

    protected ResultPartition(
        string owningTaskName,
        int partitionIndex,
        ResultPartitionID partitionId,
        ResultPartitionType partitionType,
        int numSubpartitions,
        int numTargetKeyGroups,
        ResultPartitionManager partitionManager,
        Func<IBufferPool> bufferPoolFactory)
    {
        ArgumentNullException.ThrowIfNull(owningTaskName);
        ArgumentNullException.ThrowIfNull(partitionId);
        ArgumentNullException.ThrowIfNull(partitionManager);
        if (partitionIndex < 0)
        {
            throw new ArgumentException("The partition index must be positive.");
        }

        OwningTaskName = owningTaskName;
        PartitionIndex = partitionIndex;
        PartitionId = partitionId;
        PartitionType = partitionType;
        NumberOfSubpartitions = numSubpartitions;
        NumTargetKeyGroups = numTargetKeyGroups;
        PartitionManager = partitionManager;
        _bufferPoolFactory = bufferPoolFactory;
        ResultPartitionBytes = new ResultPartitionBytesCounter(numSubpartitions);
    }

    public string OwningTaskName { get; }

    public int PartitionIndex { get; }

    public ResultPartitionID PartitionId { get; }

    /// <summary>Type of this partition. Defines the concrete subpartition implementation to use.</summary>
    public ResultPartitionType PartitionType { get; }

    public int NumberOfSubpartitions { get; }

    public int NumTargetKeyGroups { get; }

    [VisibleForTesting]
    public ResultPartitionManager PartitionManager { get; }

    /// <summary>The pool of the partition. It exists as soon as the partition is
    /// <see cref="Setup"/>.</summary>
    public IBufferPool BufferPool =>
        _bufferPool ?? throw new InvalidOperationException("The result partition has not been set up yet.");

    /// <summary>The pool of the partition, or null if the partition isn't set up yet.</summary>
    internal IBufferPool? BufferPoolOrNull => _bufferPool;

    public bool IsNumberOfPartitionConsumerUndefined { get; set; }

    public ResultPartitionBytesCounter ResultPartitionBytes { get; }

    /// <summary>The total number of queued buffers of all subpartitions.</summary>
    public abstract int GetNumberOfQueuedBuffers();

    /// <summary>The total size in bytes of queued buffers of all subpartitions.</summary>
    public abstract long GetSizeOfQueuedBuffersUnsafe();

    /// <summary>The number of queued buffers of the given target subpartition.</summary>
    public abstract int GetNumberOfQueuedBuffers(int targetSubpartition);

    public Exception? FailureCause => _cause;

    public bool IsFinished { get; private set; }

    /// <summary>
    /// Whether this partition is released.
    ///
    /// <para>A partition is released when each subpartition is either consumed and communication is closed by
    /// consumer or failed. A partition is also released if task is cancelled.</para>
    /// </summary>
    public bool IsReleased => Volatile.Read(ref _isReleased) != 0;

    public virtual Task AllDataProcessedFuture => throw new NotSupportedException();

    protected internal ICounter NumBytesOut { get; private set; } = new SimpleCounter();

    protected internal ICounter NumBuffersOut { get; private set; } = new SimpleCounter();

    /// <summary>
    /// Registers a buffer pool with this result partition.
    ///
    /// <para>There is one pool for each result partition, which is shared by all its sub partitions.</para>
    ///
    /// <para>The pool is registered with the partition *after* it as been constructed in order to conform to
    /// the life-cycle of task registrations in the <c>TaskExecutor</c>.</para>
    /// </summary>
    public void Setup()
    {
        if (_bufferPool is not null)
        {
            throw new InvalidOperationException(
                "Bug in result partition setup logic: Already registered buffer pool.");
        }

        _bufferPool = _bufferPoolFactory();
        SetupInternal();
        PartitionManager.RegisterResultPartition(this);
    }

    /// <summary>Do the subclass's own setup operation.</summary>
    protected abstract void SetupInternal();

    public int GetBuffersCountUnsafe(int targetSubpartition) =>
        BufferPool.GetBuffersCountUnsafe(targetSubpartition);

    public virtual long GetBytesInQueueUnsafe(int targetSubpartition) => 0;

    public void SetMaxOverdraftBuffersPerGate(int maxOverdraftBuffersPerGate) =>
        BufferPool.MaxOverdraftBuffersPerGate = maxOverdraftBuffersPerGate;

    // ------------------------------------------------------------------------

    public abstract void EmitRecord(ReadOnlySpan<byte> record, int targetSubpartition);

    public abstract void BroadcastRecord(ReadOnlySpan<byte> record);

    public abstract void BroadcastEvent(AbstractEvent @event, bool isPriorityEvent);

    public abstract void AlignedBarrierTimeout(long checkpointId);

    public abstract void AbortCheckpoint(long checkpointId, CheckpointException cause);

    public abstract void FlushAll();

    public abstract void Flush(int subpartitionIndex);

    public virtual void NotifyEndOfData(StopMode mode) => throw new NotSupportedException();

    /// <summary>The subpartition notifies that the corresponding downstream task have processed all the user
    /// records.</summary>
    /// <seealso cref="EndOfData"/>
    /// <param name="subpartition">The index of the subpartition sending the notification.</param>
    public virtual void OnSubpartitionAllDataProcessed(int subpartition)
    {
    }

    /// <summary>
    /// Finishes the result partition.
    ///
    /// <para>After this operation, it is not possible to add further data to the result partition.</para>
    ///
    /// <para>For BLOCKING results, this will trigger the deployment of consuming tasks.</para>
    /// </summary>
    public virtual void Finish()
    {
        CheckInProduceState();

        IsFinished = true;
    }

    public void Release(Exception? cause = null)
    {
        if (Interlocked.CompareExchange(ref _isReleased, 1, 0) == 0)
        {
            Log.LogDebug("{TaskName}: Releasing {Partition}.", OwningTaskName, this);

            // Set the error cause
            if (cause is not null)
            {
                _cause = cause;
            }

            ReleaseInternal();
        }
    }

    /// <summary>Releases all produced data including both those stored in memory and persisted on
    /// disk.</summary>
    protected abstract void ReleaseInternal();

    private void CloseBufferPool() => _bufferPool?.LazyDestroy();

    public virtual void Dispose()
    {
        CloseBufferPool();
        GC.SuppressFinalize(this);
    }

    public void Fail(Exception? cause)
    {
        // the task canceler thread will call this method to early release the output buffer pool
        CloseBufferPool();
        PartitionManager.ReleasePartition(PartitionId, cause);
    }

    public virtual void SetMetricGroup(TaskIOMetricGroup metrics)
    {
        NumBytesOut = metrics.NumBytesOutCounter;
        NumBuffersOut = metrics.NumBuffersOutCounter;
        metrics.RegisterResultPartitionBytesCounter(PartitionId.PartitionId, ResultPartitionBytes);
    }

    public IResultSubpartitionView CreateSubpartitionView(
        ResultSubpartitionIndexSet indexSet, IBufferAvailabilityListener availabilityListener)
    {
        if (indexSet.Size == 1)
        {
            return CreateSubpartitionView(indexSet.StartIndex, availabilityListener);
        }

        var unionView = new UnionResultSubpartitionView(availabilityListener, indexSet.Size);
        try
        {
            foreach (int i in indexSet.Values)
            {
                IResultSubpartitionView view = CreateSubpartitionView(i, unionView);
                unionView.NotifyViewCreated(i, view);
            }
            return unionView;
        }
        catch (Exception)
        {
            unionView.ReleaseAllResources();
            throw;
        }
    }

    /// <summary>
    /// Returns a reader for the subpartition with the given index.
    ///
    /// <para>Given that the function to merge outputs from multiple subpartition views is supported uniformly
    /// in <see cref="UnionResultSubpartitionView"/>, subclasses of <see cref="ResultPartition"/> only needs
    /// to take care of creating subpartition view for a single subpartition.</para>
    /// </summary>
    protected abstract IResultSubpartitionView CreateSubpartitionView(
        int index, IBufferAvailabilityListener availabilityListener);

    public Task GetAvailableFuture() => BufferPool.GetAvailableFuture();

    public bool IsAvailable() => BufferPool.IsAvailable();

    public bool IsApproximatelyAvailable() => BufferPool.IsApproximatelyAvailable();

    public override string ToString() =>
        FormattableString.Invariant(
            $"ResultPartition {PartitionId} [{PartitionType}, {NumberOfSubpartitions} subpartitions]");

    // ------------------------------------------------------------------------

    /// <summary>Notification when a subpartition is released.</summary>
    internal virtual void OnConsumedSubpartition(int subpartitionIndex)
    {
        if (IsReleased)
        {
            return;
        }

        Log.LogDebug(
            "{Partition}: Received release notification for subpartition {Subpartition}.",
            this,
            subpartitionIndex);
    }

    // ------------------------------------------------------------------------

    protected void CheckInProduceState()
    {
        if (IsFinished)
        {
            throw new InvalidOperationException("Partition already finished.");
        }
    }
}
