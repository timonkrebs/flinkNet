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

using FlinkNet.Metrics.Groups;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Tests.Runtime.Io.Network.Partition;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Api.Writer;

/// <summary>Not in Java: tests what each kind of <see cref="RecordWriter{T}"/> passes on to its partition,
/// and when it flushes.</summary>
public class RecordWriterCallsTest
{
    /// <summary>The kinds of writers.</summary>
    public enum Kind
    {
        Selector,
        Broadcast,
        Adaptive,
    }

    [Theory]
    [InlineData(Kind.Selector, true)]
    [InlineData(Kind.Selector, false)]
    [InlineData(Kind.Broadcast, true)]
    [InlineData(Kind.Broadcast, false)]
    [InlineData(Kind.Adaptive, true)]
    [InlineData(Kind.Adaptive, false)]
    public void TestEmit(Kind kind, bool flushAlways)
    {
        var partition = new RecordingResultPartitionWriter();
        RecordWriter<IntValue> writer = CreateWriter(kind, partition, flushAlways ? 0 : -1);

        writer.Emit(new IntValue(1));
        writer.Emit(new IntValue(2), 1);
        writer.BroadcastEmit(new IntValue(3));
        writer.BroadcastEvent(EndOfSuperstepEvent.Instance);
        writer.BroadcastEvent(EndOfSuperstepEvent.Instance, isPriorityEvent: true);
        writer.Dispose();

        string[] toFirst = ["record for 0", "flush 0"];
        string[] toSecond = ["record for 1", "flush 1"];
        string[] toAll = kind == Kind.Broadcast ? ["record for all"] : [.. toFirst, .. toSecond];
        IEnumerable<string> expected =
        [
            .. kind == Kind.Broadcast ? ["record for all", "flush all"] : toFirst,
            .. toSecond,
            .. toAll,
            "flush all",
            "EndOfSuperstepEvent",
            "flush all",
            "priority EndOfSuperstepEvent",
            "flush all",
        ];
        Assert.Equal(expected.Where(call => flushAlways || !call.StartsWith("flush")), partition.Calls);
    }

    [Fact]
    public void TestOtherCalls()
    {
        var partition = new RecordingResultPartitionWriter();
        using RecordWriter<IntValue> writer = CreateWriter(Kind.Selector, partition, timeout: -1);

        writer.AlignedBarrierTimeout(5);
        writer.AbortCheckpoint(6, new CheckpointException(CheckpointFailureReason.CheckpointExpired));
        writer.SetMetricGroup(new TaskIOMetricGroup(new UnregisteredMetricsGroup()));
        writer.SetMaxOverdraftBuffersPerGate(7);
        writer.FlushAll();

        Assert.Equal(
            ["timeout 5", "abort 6: CheckpointExpired", "metrics", "overdraft 7", "flush all"],
            partition.Calls);
    }

    /// <summary>The thread that flushes regularly flushes a last time when the writer is closed.</summary>
    [Fact]
    public void TestCloseWithFlusher()
    {
        var partition = new RecordingResultPartitionWriter();
        RecordWriter<IntValue> writer =
            CreateWriter(Kind.Selector, partition, timeout: (long)TimeSpan.FromHours(1).TotalMilliseconds);
        Assert.Empty(partition.Calls);

        writer.Dispose();
        Assert.Equal(["flush all"], partition.Calls);
    }

    [Fact]
    public void TestFlushesRegularly()
    {
        var partition = new RecordingResultPartitionWriter();
        RecordWriter<IntValue> writer = CreateWriter(Kind.Selector, partition, timeout: 1);

        Assert.True(SpinWait.SpinUntil(() => partition.Calls.Count >= 5, TimeSpan.FromSeconds(60)));

        writer.Dispose();
        int numberOfFlushes = partition.Calls.Count;
        Thread.Sleep(20);
        Assert.Equal(numberOfFlushes, partition.Calls.Count);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public void TestDelegates(int numberOfWriters)
    {
        RecordingResultPartitionWriter[] partitions =
            [.. Enumerable.Range(0, numberOfWriters).Select(_ => new RecordingResultPartitionWriter())];
        RecordWriter<IntValue>[] writers =
            [.. partitions.Select(partition => CreateWriter(Kind.Selector, partition, timeout: 3_600_000))];
        IRecordWriterDelegate<IntValue> writerDelegate = numberOfWriters == 1
            ? new SingleRecordWriter<IntValue>(writers[0])
            : new MultipleRecordWriters<IntValue>(writers);

        writerDelegate.BroadcastEvent(EndOfPartitionEvent.Instance);
        writerDelegate.SetMaxOverdraftBuffersPerGate(3);
        writerDelegate.Dispose();

        Assert.All(
            partitions,
            partition => Assert.Equal(["EndOfPartitionEvent", "overdraft 3", "flush all"], partition.Calls));
    }

    /// <summary>All partitions get an event, also if some of them fail.</summary>
    [Theory]
    [InlineData(false, true, false)]
    [InlineData(true, false, true)]
    public void TestEventFails(params bool[] fails)
    {
        RecordingResultPartitionWriter[] partitions =
            [.. fails.Select(eventsFail => new RecordingResultPartitionWriter(eventsFail))];
        using var writerDelegate = new MultipleRecordWriters<IntValue>(
            [.. partitions.Select(partition => CreateWriter(Kind.Selector, partition, timeout: -1))]);

        IOException exception = Assert.Throws<IOException>(
            () => writerDelegate.BroadcastEvent(EndOfPartitionEvent.Instance));

        Assert.All(
            partitions,
            partition => Assert.Equal("EndOfPartitionEvent", Assert.Single(partition.Calls)));
        Assert.Equal("Could not send event to downstream tasks.", exception.Message);
        if (fails.Count(eventsFail => eventsFail) == 1)
        {
            Assert.Equal("test", exception.InnerException!.Message);
        }
        else
        {
            AggregateException causes = Assert.IsType<AggregateException>(exception.InnerException);
            Assert.Equal(2, causes.InnerExceptions.Count);
        }
    }

    private static RecordWriter<IntValue> CreateWriter(
        Kind kind, RecordingResultPartitionWriter partition, long timeout)
    {
        var builder = new RecordWriterBuilder<IntValue>();
        builder.SetTimeout(timeout).SetEnabledAdaptivePartitioner(kind == Kind.Adaptive);
        if (kind == Kind.Broadcast)
        {
            builder.SetChannelSelector(new BroadcastSelector());
        }
        return builder.Build(partition);
    }

    private sealed class BroadcastSelector : IChannelSelector<IntValue>
    {
        public bool IsBroadcast => true;

        public void Setup(int numberOfChannels)
        {
        }

        public int SelectChannel(IntValue record) => throw new NotSupportedException();
    }
}
