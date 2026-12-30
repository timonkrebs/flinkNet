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
using FlinkNet.Runtime.Metrics.Groups;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition;

/// <summary>A partition with two subpartitions that records what a writer calls. An event fails if
/// <paramref name="eventsFail"/> is set.</summary>
public sealed class RecordingResultPartitionWriter(bool eventsFail = false) : MockResultPartitionWriter
{
    private readonly List<string> _calls = [];

    /// <summary>The calls so far. A thread of the writer can flush at the same time.</summary>
    public IReadOnlyList<string> Calls
    {
        get
        {
            lock (_calls)
            {
                return [.. _calls];
            }
        }
    }

    public override int NumberOfSubpartitions => 2;

    public override void EmitRecord(ReadOnlySpan<byte> record, int targetSubpartition) =>
        Add($"record for {targetSubpartition}");

    public override void BroadcastRecord(ReadOnlySpan<byte> record) => Add("record for all");

    public override void BroadcastEvent(AbstractEvent @event, bool isPriorityEvent)
    {
        Add(isPriorityEvent ? $"priority {@event.GetType().Name}" : @event.GetType().Name);
        if (eventsFail)
        {
            throw new IOException("test");
        }
    }

    public override void Flush(int subpartitionIndex) => Add($"flush {subpartitionIndex}");

    public override void FlushAll() => Add("flush all");

    public override void AlignedBarrierTimeout(long checkpointId) => Add($"timeout {checkpointId}");

    public override void AbortCheckpoint(long checkpointId, CheckpointException cause) =>
        Add($"abort {checkpointId}: {cause.CheckpointFailureReason}");

    public override void SetMetricGroup(TaskIOMetricGroup metrics) => Add("metrics");

    public override void SetMaxOverdraftBuffersPerGate(int maxOverdraftBuffersPerGate) =>
        Add($"overdraft {maxOverdraftBuffersPerGate}");

    private void Add(string call)
    {
        lock (_calls)
        {
            _calls.Add(call);
        }
    }
}
