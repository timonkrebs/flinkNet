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

using FlinkNet.Core.Io;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition;

/// <summary>A partition that tells whether the thread which flushes it is still running, and how many
/// elements it has got.</summary>
public sealed class FlushCountingResultPartitionWriter : MockResultPartitionWriter
{
    private int _flushes;

    public int Records { get; private set; }

    public int Events { get; private set; }

    /// <summary>Creates a writer with a thread that flushes the partition every millisecond.</summary>
    public RecordWriter<T> CreateWriter<T>()
        where T : IIOReadableWritable => new RecordWriterBuilder<T>().SetTimeout(1).Build(this);

    /// <summary>Waits until the partition is flushed once more.</summary>
    public void WaitForFlush()
    {
        int flushes = Volatile.Read(ref _flushes);
        Assert.True(
            SpinWait.SpinUntil(() => Volatile.Read(ref _flushes) > flushes, TimeSpan.FromSeconds(60)));
    }

    public void AssertNoMoreFlushes()
    {
        int flushes = Volatile.Read(ref _flushes);
        Thread.Sleep(20);
        Assert.Equal(flushes, Volatile.Read(ref _flushes));
    }

    public override void FlushAll() => Interlocked.Increment(ref _flushes);

    public override void EmitRecord(ReadOnlySpan<byte> record, int targetSubpartition) => Records++;

    public override void BroadcastRecord(ReadOnlySpan<byte> record) => Records++;

    public override void BroadcastEvent(AbstractEvent @event, bool isPriorityEvent) => Events++;
}
