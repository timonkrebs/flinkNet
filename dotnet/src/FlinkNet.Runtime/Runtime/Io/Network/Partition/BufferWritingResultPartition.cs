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
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Runtime.Metrics.Groups;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Io.Network.Partition;

/// <summary>
/// A <see cref="ResultPartition"/> which writes buffers directly to <see cref="ResultSubpartition"/>s. This
/// is in contrast to implementations where records are written to a joint structure, from which the
/// subpartitions draw the data after the write phase is finished, for example the sort-based partitioning.
///
/// <para>To avoid confusion: On the read side, all subpartitions return buffers (and backlog) to be
/// transported through the network.</para>
/// </summary>
public abstract class BufferWritingResultPartition : ResultPartition
{
    /// <summary>For non-broadcast mode, each subpartition maintains a separate BufferBuilder which might be
    /// null.</summary>
    private readonly BufferBuilder?[] _unicastBufferBuilders;

    private readonly long[] _writtenBytesPerSubpartition;

    /// <summary>For broadcast mode, a single BufferBuilder is shared by all subpartitions.</summary>
    private BufferBuilder? _broadcastBufferBuilder;

    protected BufferWritingResultPartition(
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
            partitionType,
            subpartitions.Length,
            numTargetKeyGroups,
            partitionManager,
            bufferPoolFactory)
    {
        AllPartitions = subpartitions;
        _unicastBufferBuilders = new BufferBuilder?[subpartitions.Length];
        _writtenBytesPerSubpartition = new long[subpartitions.Length];
    }

    /// <summary>The subpartitions of this partition. At least one.</summary>
    [VisibleForTesting]
    public ResultSubpartition[] AllPartitions { get; }

    [VisibleForTesting]
    public TimerGauge HardBackPressuredTimeMsPerSecond { get; private set; } = new();

    protected override void SetupInternal()
    {
        if (BufferPool.NumberOfRequiredMemorySegments < NumberOfSubpartitions)
        {
            throw new InvalidOperationException(
                "Bug in result partition setup logic: Buffer pool has not enough guaranteed buffers for this "
                    + "result partition.");
        }
    }

    public override int GetNumberOfQueuedBuffers()
    {
        int totalBuffers = 0;

        foreach (ResultSubpartition subpartition in AllPartitions)
        {
            totalBuffers += subpartition.UnsynchronizedGetNumberOfQueuedBuffers();
        }

        return totalBuffers;
    }

    public override long GetSizeOfQueuedBuffersUnsafe()
    {
        long totalWrittenBytes = 0;
        foreach (long writtenBytes in _writtenBytesPerSubpartition)
        {
            totalWrittenBytes += writtenBytes;
        }

        long totalNumberOfBytes = 0;
        foreach (ResultSubpartition subpartition in AllPartitions)
        {
            totalNumberOfBytes += Math.Max(0, subpartition.TotalNumberOfBytesUnsafe);
        }

        return totalWrittenBytes - totalNumberOfBytes;
    }

    public override long GetBytesInQueueUnsafe(int targetSubpartition) =>
        _writtenBytesPerSubpartition[targetSubpartition]
            - AllPartitions[targetSubpartition].TotalNumberOfBytesUnsafe;

    public override int GetNumberOfQueuedBuffers(int targetSubpartition) =>
        targetSubpartition >= 0 && targetSubpartition < NumberOfSubpartitions
            ? AllPartitions[targetSubpartition].UnsynchronizedGetNumberOfQueuedBuffers()
            : throw new ArgumentOutOfRangeException(nameof(targetSubpartition));

    protected void FlushSubpartition(int targetSubpartition, bool finishProducers)
    {
        if (finishProducers)
        {
            FinishBroadcastBufferBuilder();
            FinishUnicastBufferBuilder(targetSubpartition);
        }

        AllPartitions[targetSubpartition].Flush();
    }

    protected void FlushAllSubpartitions(bool finishProducers)
    {
        if (finishProducers)
        {
            FinishBroadcastBufferBuilder();
            FinishUnicastBufferBuilders();
        }

        foreach (ResultSubpartition subpartition in AllPartitions)
        {
            subpartition.Flush();
        }
    }

    public override void EmitRecord(ReadOnlySpan<byte> record, int targetSubpartition)
    {
        _writtenBytesPerSubpartition[targetSubpartition] += record.Length;

        BufferBuilder buffer = AppendUnicastDataForNewRecord(ref record, targetSubpartition);

        while (!record.IsEmpty)
        {
            // full buffer, partial record
            FinishUnicastBufferBuilder(targetSubpartition);
            buffer = AppendUnicastDataForRecordContinuation(ref record, targetSubpartition);
        }

        if (buffer.IsFull)
        {
            // full buffer, full record
            FinishUnicastBufferBuilder(targetSubpartition);
        }

        // partial buffer, full record
    }

    public override void BroadcastRecord(ReadOnlySpan<byte> record)
    {
        for (int i = 0; i < _writtenBytesPerSubpartition.Length; i++)
        {
            _writtenBytesPerSubpartition[i] += record.Length;
        }

        BufferBuilder buffer = AppendBroadcastDataForNewRecord(ref record);

        while (!record.IsEmpty)
        {
            // full buffer, partial record
            FinishBroadcastBufferBuilder();
            buffer = AppendBroadcastDataForRecordContinuation(ref record);
        }

        if (buffer.IsFull)
        {
            // full buffer, full record
            FinishBroadcastBufferBuilder();
        }

        // partial buffer, full record
    }

    public override void BroadcastEvent(AbstractEvent @event, bool isPriorityEvent)
    {
        CheckInProduceState();
        FinishBroadcastBufferBuilder();
        FinishUnicastBufferBuilders();

        using BufferConsumer eventBufferConsumer = EventSerializer.ToBufferConsumer(@event, isPriorityEvent);
        for (int i = 0; i < AllPartitions.Length; i++)
        {
            // Retain the buffer so that it can be recycled by each subpartition of targetPartition
            AllPartitions[i].Add(eventBufferConsumer.Copy(), 0);
            _writtenBytesPerSubpartition[i] += eventBufferConsumer.WrittenBytes;
        }
    }

    public override void AlignedBarrierTimeout(long checkpointId)
    {
        foreach (ResultSubpartition subpartition in AllPartitions)
        {
            subpartition.AlignedBarrierTimeout(checkpointId);
        }
    }

    public override void AbortCheckpoint(long checkpointId, CheckpointException cause)
    {
        foreach (ResultSubpartition subpartition in AllPartitions)
        {
            subpartition.AbortCheckpoint(checkpointId, cause);
        }
    }

    public override void SetMetricGroup(TaskIOMetricGroup metrics)
    {
        base.SetMetricGroup(metrics);
        HardBackPressuredTimeMsPerSecond = metrics.HardBackPressuredTimePerSecond;
    }

    protected override IResultSubpartitionView CreateSubpartitionView(
        int subpartitionIndex, IBufferAvailabilityListener availabilityListener)
    {
        if (subpartitionIndex < 0 || subpartitionIndex >= NumberOfSubpartitions)
        {
            throw new IndexOutOfRangeException(
                $"Subpartition not found. Index: {subpartitionIndex}, Size: {NumberOfSubpartitions}");
        }
        if (IsReleased)
        {
            throw new InvalidOperationException("Partition released.");
        }

        IResultSubpartitionView readView =
            AllPartitions[subpartitionIndex].CreateReadView(availabilityListener);

        Log.LogDebug("Created {ReadView}", readView);

        return readView;
    }

    public override void Finish()
    {
        FinishBroadcastBufferBuilder();
        FinishUnicastBufferBuilders();

        for (int i = 0; i < AllPartitions.Length; i++)
        {
            _writtenBytesPerSubpartition[i] += AllPartitions[i].Finish();
        }

        base.Finish();
    }

    protected override void ReleaseInternal()
    {
        // Release all subpartitions
        foreach (ResultSubpartition subpartition in AllPartitions)
        {
            try
            {
                subpartition.Release();
            }
            // Catch this in order to ensure that release is called on all subpartitions
            catch (Exception e)
            {
                Log.LogError(e, "Error during release of result subpartition: {Message}", e.Message);
            }
        }
    }

    public override void Dispose()
    {
        // We can not close these buffers in the release method because of the potential race condition. This
        // close method will be only called from the Task thread itself.
        _broadcastBufferBuilder?.Dispose();
        _broadcastBufferBuilder = null;
        for (int i = 0; i < _unicastBufferBuilders.Length; ++i)
        {
            _unicastBufferBuilders[i]?.Dispose();
            _unicastBufferBuilders[i] = null;
        }
        base.Dispose();
    }

    private BufferBuilder AppendUnicastDataForNewRecord(ref ReadOnlySpan<byte> record, int targetSubpartition)
    {
        BufferBuilder? buffer = _unicastBufferBuilders[targetSubpartition];

        if (buffer is null)
        {
            buffer = RequestNewUnicastBufferBuilder(targetSubpartition);
            AddToSubpartition(buffer, targetSubpartition, 0, record.Length);
        }

        Append(ref record, buffer);

        return buffer;
    }

    /// <summary>Appends as much of the record as fits into the buffer, and removes these bytes from the
    /// record.</summary>
    /// <returns>the number of appended bytes</returns>
    private int Append(ref ReadOnlySpan<byte> record, BufferBuilder buffer)
    {
        // Try to avoid hard back-pressure in the subsequent calls to request buffers by ignoring Buffer
        // Debloater hints and extending the buffer if possible (trim). This decreases the probability of hard
        // back-pressure in cases when the output size varies significantly and BD suggests too small values.
        // The hint will be re-applied on the next iteration.
        if (record.Length >= buffer.WritableBytes)
        {
            // This 2nd check is expensive, so it shouldn't be re-ordered. However, it has the same cost as
            // the subsequent call to request buffer, so it doesn't affect the performance much.
            if (!BufferPool.IsAvailable())
            {
                // add 1 byte to prevent immediately flushing the buffer and potentially fit the next record
                int newSize = buffer.MaxCapacity + (record.Length - buffer.WritableBytes) + 1;
                buffer.Trim(Math.Max(buffer.MaxCapacity, newSize));
            }
        }

        int appendedBytes = buffer.AppendAndCommit(record);
        record = record[appendedBytes..];
        return appendedBytes;
    }

    private void AddToSubpartition(
        BufferBuilder buffer, int targetSubpartition, int partialRecordLength, int minDesirableBufferSize)
    {
        int desirableBufferSize = AllPartitions[targetSubpartition].Add(
            buffer.CreateBufferConsumerFromBeginning(), partialRecordLength);

        ResizeBuffer(buffer, desirableBufferSize, minDesirableBufferSize);
    }

    protected int AddToSubpartition(
        int targetSubpartition, BufferConsumer bufferConsumer, int partialRecordLength)
    {
        _writtenBytesPerSubpartition[targetSubpartition] += bufferConsumer.WrittenBytes;
        return AllPartitions[targetSubpartition].Add(bufferConsumer, partialRecordLength);
    }

    private static void ResizeBuffer(
        BufferBuilder buffer, int desirableBufferSize, int minDesirableBufferSize)
    {
        if (desirableBufferSize > 0)
        {
            // !! If some of partial data has written already to this buffer, the result size can not be less
            // than written value.
            buffer.Trim(Math.Max(minDesirableBufferSize, desirableBufferSize));
        }
    }

    private BufferBuilder AppendUnicastDataForRecordContinuation(
        ref ReadOnlySpan<byte> remainingRecordBytes, int targetSubpartition)
    {
        BufferBuilder buffer = RequestNewUnicastBufferBuilder(targetSubpartition);
        // !! Be aware, in case of partialRecordBytes != 0, partial length and data has to `AppendAndCommit`
        // first before consumer is created. Otherwise it would be confused with the case the buffer starting
        // with a complete record.
        // !! The next two lines can not change order.
        int partialRecordBytes = Append(ref remainingRecordBytes, buffer);
        AddToSubpartition(buffer, targetSubpartition, partialRecordBytes, partialRecordBytes);

        return buffer;
    }

    private BufferBuilder AppendBroadcastDataForNewRecord(ref ReadOnlySpan<byte> record)
    {
        BufferBuilder? buffer = _broadcastBufferBuilder;

        if (buffer is null)
        {
            buffer = RequestNewBroadcastBufferBuilder();
            CreateBroadcastBufferConsumers(buffer, 0, record.Length);
        }

        Append(ref record, buffer);

        return buffer;
    }

    private BufferBuilder AppendBroadcastDataForRecordContinuation(
        ref ReadOnlySpan<byte> remainingRecordBytes)
    {
        BufferBuilder buffer = RequestNewBroadcastBufferBuilder();
        // !! Be aware, in case of partialRecordBytes != 0, partial length and data has to `AppendAndCommit`
        // first before consumer is created. Otherwise it would be confused with the case the buffer starting
        // with a complete record.
        // !! The next two lines can not change order.
        int partialRecordBytes = Append(ref remainingRecordBytes, buffer);
        CreateBroadcastBufferConsumers(buffer, partialRecordBytes, partialRecordBytes);

        return buffer;
    }

    private void CreateBroadcastBufferConsumers(
        BufferBuilder buffer, int partialRecordBytes, int minDesirableBufferSize)
    {
        using BufferConsumer consumer = buffer.CreateBufferConsumerFromBeginning();
        int desirableBufferSize = int.MaxValue;
        foreach (ResultSubpartition subpartition in AllPartitions)
        {
            int subPartitionBufferSize = subpartition.Add(consumer.Copy(), partialRecordBytes);
            if (subPartitionBufferSize != ResultSubpartition.AddBufferErrorCode)
            {
                desirableBufferSize = Math.Min(desirableBufferSize, subPartitionBufferSize);
            }
        }
        ResizeBuffer(buffer, desirableBufferSize, minDesirableBufferSize);
    }

    private BufferBuilder RequestNewUnicastBufferBuilder(int targetSubpartition)
    {
        CheckInProduceState();
        EnsureUnicastMode();
        BufferBuilder bufferBuilder = RequestNewBufferBuilderFromPool(targetSubpartition);
        _unicastBufferBuilders[targetSubpartition] = bufferBuilder;

        return bufferBuilder;
    }

    private BufferBuilder RequestNewBroadcastBufferBuilder()
    {
        CheckInProduceState();
        EnsureBroadcastMode();

        BufferBuilder bufferBuilder = RequestNewBufferBuilderFromPool(0);
        _broadcastBufferBuilder = bufferBuilder;
        return bufferBuilder;
    }

    private BufferBuilder RequestNewBufferBuilderFromPool(int targetSubpartition)
    {
        BufferBuilder? bufferBuilder = BufferPool.RequestBufferBuilder(targetSubpartition);
        if (bufferBuilder is not null)
        {
            return bufferBuilder;
        }

        HardBackPressuredTimeMsPerSecond.MarkStart();
        try
        {
            return BufferPool.RequestBufferBuilderBlocking(targetSubpartition);
        }
        catch (ThreadInterruptedException e)
        {
            throw new IOException("Interrupted while waiting for buffer", e);
        }
        finally
        {
            HardBackPressuredTimeMsPerSecond.MarkEnd();
        }
    }

    private void FinishUnicastBufferBuilder(int targetSubpartition)
    {
        BufferBuilder? bufferBuilder = _unicastBufferBuilders[targetSubpartition];
        if (bufferBuilder is not null)
        {
            int bytes = bufferBuilder.Finish();
            ResultPartitionBytes.Inc(targetSubpartition, bytes);
            NumBytesOut.Inc(bytes);
            NumBuffersOut.Inc();
            _unicastBufferBuilders[targetSubpartition] = null;
            bufferBuilder.Dispose();
        }
    }

    private void FinishUnicastBufferBuilders()
    {
        for (int subpartition = 0; subpartition < NumberOfSubpartitions; subpartition++)
        {
            FinishUnicastBufferBuilder(subpartition);
        }
    }

    private void FinishBroadcastBufferBuilder()
    {
        if (_broadcastBufferBuilder is not null)
        {
            // PORT NOTE: Java counts the bytes of all subpartitions with an int, which can overflow.
            long bytes = _broadcastBufferBuilder.Finish();
            ResultPartitionBytes.IncAll(bytes);
            NumBytesOut.Inc(bytes * NumberOfSubpartitions);
            NumBuffersOut.Inc(NumberOfSubpartitions);
            _broadcastBufferBuilder.Dispose();
            _broadcastBufferBuilder = null;
        }
    }

    private void EnsureUnicastMode() => FinishBroadcastBufferBuilder();

    private void EnsureBroadcastMode() => FinishUnicastBufferBuilders();
}
