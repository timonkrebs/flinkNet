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

using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Metrics.Groups;

namespace FlinkNet.Runtime.Io.Network.Api.Writer;

/// <summary>
/// A record-oriented runtime result writer API for producing results.
///
/// <para>If <see cref="IDisposable.Dispose"/> is called before <see cref="Fail"/> or <see cref="Finish"/>, it
/// abruptly triggers failure and cancellation of production. In this case <see cref="Fail"/> still needs to
/// be called afterwards to fully release all resources associated the partition and propagate failure cause
/// to the consumer if possible.</para>
///
/// <para>Disposing the writer releases the allocated resource, for example the buffer pool.</para>
/// </summary>
public interface IResultPartitionWriter : IAvailabilityProvider, IDisposable
{
    /// <summary>Setup partition, potentially heavy-weight, blocking operation comparing to just
    /// creation.</summary>
    void Setup();

    ResultPartitionID PartitionId { get; }

    int NumberOfSubpartitions { get; }

    int NumTargetKeyGroups { get; }

    /// <summary>Sets the max overdraft buffer size of per gate.</summary>
    void SetMaxOverdraftBuffersPerGate(int maxOverdraftBuffersPerGate);

    /// <summary>Writes the given serialized record to the target subpartition.</summary>
    void EmitRecord(ReadOnlySpan<byte> record, int targetSubpartition);

    long GetBytesInQueueUnsafe(int targetSubpartition) => 0;

    int GetBuffersCountUnsafe(int targetSubpartition) => 0;

    /// <summary>Writes the given serialized record to all subpartitions. One can also achieve the same effect
    /// by emitting the same record to all subpartitions one by one, however, this method can have better
    /// performance for the underlying implementation can do some optimizations, for example coping the given
    /// serialized record only once to a shared channel which can be consumed by all subpartitions.</summary>
    void BroadcastRecord(ReadOnlySpan<byte> record);

    /// <summary>Writes the given <see cref="AbstractEvent"/> to all subpartitions.</summary>
    void BroadcastEvent(AbstractEvent @event, bool isPriorityEvent);

    /// <summary>Timeout the aligned barrier to unaligned barrier.</summary>
    void AlignedBarrierTimeout(long checkpointId);

    /// <summary>Abort the checkpoint.</summary>
    void AbortCheckpoint(long checkpointId, CheckpointException cause);

    /// <summary>Notifies the downstream tasks that this <c>IResultPartitionWriter</c> have emitted all the
    /// user records.</summary>
    /// <param name="mode">tells if we should flush all records or not (it is false in case of
    /// stop-with-savepoint (--no-drain))</param>
    void NotifyEndOfData(StopMode mode);

    /// <summary>Gets the future indicating whether all the records has been processed by the downstream
    /// tasks.</summary>
    Task AllDataProcessedFuture { get; }

    /// <summary>Sets the metric group for the <see cref="IResultPartitionWriter"/>.</summary>
    void SetMetricGroup(TaskIOMetricGroup metrics);

    /// <summary>Returns a reader for the subpartition with the given index range.</summary>
    IResultSubpartitionView CreateSubpartitionView(
        ResultSubpartitionIndexSet indexSet, IBufferAvailabilityListener availabilityListener);

    /// <summary>Manually trigger the consumption of data from all subpartitions.</summary>
    void FlushAll();

    /// <summary>Manually trigger the consumption of data from the given subpartitions.</summary>
    void Flush(int subpartitionIndex);

    /// <summary>
    /// Fail the production of the partition.
    ///
    /// <para>This method propagates non-null failure causes to consumers on a best-effort basis. This call
    /// also leads to the release of all resources associated with the partition. Closing of the partition is
    /// still needed afterwards if it has not been done before.</para>
    /// </summary>
    /// <param name="cause">failure cause</param>
    void Fail(Exception? cause);

    /// <summary>
    /// Successfully finish the production of the partition.
    ///
    /// <para>Closing of partition is still needed afterwards.</para>
    /// </summary>
    void Finish();

    bool IsFinished { get; }

    /// <summary>Releases the partition writer which releases the produced data and no reader can consume the
    /// partition any more.</summary>
    void Release(Exception? cause = null);

    bool IsReleased { get; }
}
