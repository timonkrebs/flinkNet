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
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Metrics.Groups;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition;

/// <summary>Dummy behaviours of <see cref="IResultPartitionWriter"/> for test purpose.</summary>
public class MockResultPartitionWriter : IResultPartitionWriter
{
    public ResultPartitionID PartitionId { get; } = new();

    public virtual int NumberOfSubpartitions => 1;

    public virtual int NumTargetKeyGroups => 1;

    public virtual Task AllDataProcessedFuture => Task.CompletedTask;

    public bool IsFinished => false;

    public bool IsReleased => false;

    public virtual void Setup()
    {
    }

    public virtual void SetMaxOverdraftBuffersPerGate(int maxOverdraftBuffersPerGate)
    {
    }

    public virtual long GetBytesInQueueUnsafe(int targetSubpartition) => 0;

    public virtual int GetBuffersCountUnsafe(int targetSubpartition) => 0;

    public virtual void EmitRecord(ReadOnlySpan<byte> record, int targetSubpartition)
    {
    }

    public virtual void BroadcastRecord(ReadOnlySpan<byte> record)
    {
    }

    public virtual void BroadcastEvent(AbstractEvent @event, bool isPriorityEvent)
    {
    }

    public virtual void AlignedBarrierTimeout(long checkpointId)
    {
    }

    public virtual void AbortCheckpoint(long checkpointId, CheckpointException cause)
    {
    }

    public virtual void NotifyEndOfData(StopMode mode)
    {
    }

    public virtual void SetMetricGroup(TaskIOMetricGroup metrics)
    {
    }

    public IResultSubpartitionView CreateSubpartitionView(
        ResultSubpartitionIndexSet indexSet, IBufferAvailabilityListener availabilityListener) =>
        throw new NotSupportedException();

    public virtual void FlushAll()
    {
    }

    public virtual void Flush(int subpartitionIndex)
    {
    }

    public void Fail(Exception? cause)
    {
    }

    public void Finish()
    {
    }

    public void Release(Exception? cause = null)
    {
    }

    public virtual Task GetAvailableFuture() => Task.CompletedTask;

    public void Dispose() => GC.SuppressFinalize(this);
}
