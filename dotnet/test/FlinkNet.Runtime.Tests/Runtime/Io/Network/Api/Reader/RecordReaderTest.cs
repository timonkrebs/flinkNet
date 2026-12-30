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
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Reader;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.Util.Event;
using FlinkNet.Tests.Runtime.Io.Network.Util;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Api.Reader;

/// <summary>Not in Java: tests of the <see cref="RecordReader{T}"/> and the
/// <see cref="MutableRecordReader{T}"/>, together with the writers, the partitions and the gates.</summary>
public class RecordReaderTest
{
    /// <summary>Several tasks send records to several others, with much less memory than all the records
    /// need. Most records span several buffers, and others share one.</summary>
    [Theory]
    [InlineData(ResultPartitionType.Pipelined, 0L)]
    [InlineData(ResultPartitionType.PipelinedBounded, 0L)]
    [InlineData(ResultPartitionType.PipelinedBounded, 1L)]
    [InlineData(ResultPartitionType.PipelinedBounded, -1L)]
    public void TestExchange(ResultPartitionType partitionType, long flushTimeout)
    {
        const int NumberOfProducers = 3;
        const int NumberOfConsumers = 4;
        const int NumberOfRecords = 3_000;
        using var exchange = new LocalExchange(numberOfBuffers: 100);

        ResultPartition[] partitions =
        [
            .. Enumerable.Range(0, NumberOfProducers)
                .Select(_ => exchange.CreatePartition(NumberOfConsumers, partitionType)),
        ];
        ResultPartitionID[] partitionIds = [.. partitions.Select(partition => partition.PartitionId)];
        SingleInputGate[] gates =
        [
            .. Enumerable.Range(0, NumberOfConsumers)
                .Select(i => exchange.CreateGate(new ResultSubpartitionIndexSet(i), partitionIds)),
        ];

        IEnumerable<TestThread> producers = partitions.Select((partition, producer) => TestThread.Start(() =>
        {
            RecordWriter<TestRecord> writer = new RecordWriterBuilder<TestRecord>()
                .SetTimeout(flushTimeout)
                .SetTaskName("producer")
                .Build(partition);
            var random = new Random(producer);
            for (int number = 0; number < NumberOfRecords; number++)
            {
                writer.Emit(TestRecord.Create(random, producer, number), number % NumberOfConsumers);
            }
            writer.BroadcastEmit(TestRecord.Create(random, producer, NumberOfRecords));
            partition.Finish();
            writer.Dispose();
            partition.Dispose();
        }));

        IEnumerable<TestThread> consumers = gates.Select((gate, consumer) => TestThread.Start(() =>
        {
            int[] next = [.. Enumerable.Repeat(consumer, NumberOfProducers)];
            foreach (TestRecord record in ReadAll(gate, mutable: consumer % 2 == 0))
            {
                Assert.True(record.IsComplete);
                Assert.Equal(next[record.Producer], record.Number);
                next[record.Producer] = Math.Min(record.Number + NumberOfConsumers, NumberOfRecords);
                if (record.Number == NumberOfRecords)
                {
                    next[record.Producer] = int.MaxValue;
                }
            }
            Assert.All(next, number => Assert.Equal(int.MaxValue, number));
            Assert.True(gate.IsFinished);
            gate.Dispose();
        }));

        foreach (TestThread thread in producers.Concat(consumers).ToList())
        {
            thread.Sync();
        }
        exchange.AssertAllBuffersGivenBack();
    }

    /// <summary>Records that are much larger than all the buffers together.</summary>
    [Fact]
    public void TestLargeRecords()
    {
        using var exchange = new LocalExchange(numberOfBuffers: 16, bufferSize: 1024);
        ResultPartition partition = exchange.CreatePartition(1);
        SingleInputGate gate = exchange.CreateGate(new ResultSubpartitionIndexSet(0), partition.PartitionId);

        TestThread producer = TestThread.Start(() =>
        {
            using RecordWriter<TestRecord> writer = new RecordWriterBuilder<TestRecord>().Build(partition);
            for (int number = 0; number < 5; number++)
            {
                writer.Emit(new TestRecord(0, number, new byte[number * 1_000_000]));
            }
            partition.Finish();
            partition.Dispose();
        });

        Assert.Equal(
            [0, 1_000_000, 2_000_000, 3_000_000, 4_000_000],
            ReadAll(gate, mutable: false).Select(record => record.Length));
        producer.Sync();
        gate.Dispose();
        exchange.AssertAllBuffersGivenBack();
    }

    [Fact]
    public void TestHasNext()
    {
        using var exchange = new LocalExchange();
        ResultPartition partition = exchange.CreatePartition(1);
        using (RecordWriter<TestRecord> writer = new RecordWriterBuilder<TestRecord>().Build(partition))
        {
            writer.Emit(new TestRecord(1, 2, [3]));
            writer.Emit(new TestRecord(4, 5, [6, 7]));
            partition.Finish();
            partition.Dispose();
        }

        SingleInputGate gate = exchange.CreateGate(new ResultSubpartitionIndexSet(0), partition.PartitionId);
        var reader = new RecordReader<TestRecord>(gate, []);
        Assert.False(reader.IsFinished);
        Assert.True(reader.HasNext());
        Assert.True(reader.HasNext());
        TestRecord first = reader.Next()!;
        TestRecord second = reader.Next()!;
        Assert.Equal((1, 2, 1), (first.Producer, first.Number, first.Length));
        Assert.Equal((4, 5, 2), (second.Producer, second.Number, second.Length));

        Assert.False(reader.HasNext());
        Assert.Null(reader.Next());
        Assert.True(reader.IsFinished);
        Assert.False(reader.HasNext());
        gate.Dispose();
        exchange.AssertAllBuffersGivenBack();
    }

    /// <summary>A reader that stops in the middle of a record gives its buffers back.</summary>
    [Fact]
    public void TestClearBuffers()
    {
        using var exchange = new LocalExchange();
        ResultPartition partition = exchange.CreatePartition(1);
        SingleInputGate gate = exchange.CreateGate(new ResultSubpartitionIndexSet(0), partition.PartitionId);
        using (RecordWriter<TestRecord> writer = new RecordWriterBuilder<TestRecord>().Build(partition))
        {
            writer.Emit(new TestRecord(0, 0, []));
            writer.Emit(new TestRecord(0, 1, new byte[300]));
            partition.FlushAll();
        }

        var reader = new MutableRecordReader<TestRecord>(gate, []);
        var record = new TestRecord();
        Assert.True(reader.Next(record));
        Assert.Equal(0, record.Length);

        // The first buffer has a part of the next record.
        partition.Release();
        partition.Dispose();
        gate.Dispose();
        Assert.Equal(1023, exchange.NetworkBufferPool.NumberOfAvailableMemorySegments);
        reader.ClearBuffers();
        exchange.AssertAllBuffersGivenBack();
    }

    /// <summary>The records of an iteration come in supersteps. An event ends each of them, for all
    /// channels.</summary>
    [Fact]
    public void TestSupersteps()
    {
        using var exchange = new LocalExchange();
        ResultPartition[] partitions = [exchange.CreatePartition(1), exchange.CreatePartition(1)];
        foreach (ResultPartition partition in partitions)
        {
            using RecordWriter<TestRecord> writer = new RecordWriterBuilder<TestRecord>().Build(partition);
            for (int superstep = 0; superstep < 3; superstep++)
            {
                writer.Emit(new TestRecord(0, superstep, []));
                writer.BroadcastEvent(EndOfSuperstepEvent.Instance);
            }
            partition.Finish();
            partition.Dispose();
        }

        SingleInputGate gate = exchange.CreateGate(
            new ResultSubpartitionIndexSet(0), partitions[0].PartitionId, partitions[1].PartitionId);
        var reader = new RecordReader<TestRecord>(gate, []);
        reader.SetIterativeReader();
        for (int superstep = 0; superstep < 3; superstep++)
        {
            Assert.Equal(superstep, reader.Next()!.Number);
            Assert.Equal(superstep, reader.Next()!.Number);
            Assert.False(reader.HasNext());
            Assert.True(reader.HasReachedEndOfSuperstep);
            Assert.False(reader.IsFinished);
            reader.StartNextSuperstep();
        }

        Assert.False(reader.HasNext());
        Assert.True(reader.IsFinished);
        gate.Dispose();
        exchange.AssertAllBuffersGivenBack();
    }

    /// <summary>Events flow in both directions.</summary>
    [Fact]
    public void TestTaskEvents()
    {
        using var exchange = new LocalExchange();
        ResultPartition partition = exchange.CreatePartition(1);
        var producerListener = new RecordingListener();
        exchange.TaskEventDispatcher.SubscribeToEvent(
            partition.PartitionId, producerListener, typeof(TestTaskEvent));
        using (RecordWriter<TestRecord> writer = new RecordWriterBuilder<TestRecord>().Build(partition))
        {
            writer.BroadcastEvent(new TestTaskEvent(1.5, 2));
            writer.Emit(new TestRecord(0, 1, []));
            partition.Finish();
            partition.Dispose();
        }

        SingleInputGate gate = exchange.CreateGate(new ResultSubpartitionIndexSet(0), partition.PartitionId);
        var consumerListener = new RecordingListener();
        IReader<TestRecord> reader = new RecordReader<TestRecord>(gate, []);
        reader.RegisterTaskEventListener(consumerListener, typeof(TestTaskEvent));
        Assert.True(reader.HasNext());
        Assert.Equal([new TestTaskEvent(1.5, 2)], consumerListener.Events);

        reader.SendTaskEvent(new TestTaskEvent(3.5, 4));
        Assert.Equal([new TestTaskEvent(3.5, 4)], producerListener.Events);

        // the producer has ended
        exchange.TaskEventDispatcher.UnregisterPartition(partition.PartitionId);
        IOException exception =
            Assert.Throws<IOException>(() => reader.SendTaskEvent(new TestTaskEvent(5.5, 6)));
        Assert.Contains("The producer could not be found.", exception.Message);

        reader.Next();
        Assert.False(reader.HasNext());
        gate.Dispose();
        exchange.AssertAllBuffersGivenBack();
    }

    /// <summary>A record whose <see cref="IIOReadableWritable.Read"/> reads less than what was written breaks
    /// the following records.</summary>
    [Fact]
    public void TestBrokenSerialization()
    {
        using var exchange = new LocalExchange();
        ResultPartition partition = exchange.CreatePartition(1);
        using (RecordWriter<BrokenRecord> writer = new RecordWriterBuilder<BrokenRecord>().Build(partition))
        {
            writer.Emit(new BrokenRecord());
            partition.Finish();
            partition.Dispose();
        }

        SingleInputGate gate = exchange.CreateGate(new ResultSubpartitionIndexSet(0), partition.PartitionId);
        var reader = new RecordReader<BrokenRecord>(gate, []);
        IOException exception = Assert.Throws<IOException>(() => reader.HasNext());
        Assert.Contains("broken", exception.Message, StringComparison.OrdinalIgnoreCase);
        reader.ClearBuffers();
        gate.Dispose();
        exchange.AssertAllBuffersGivenBack();
    }

    private static IEnumerable<TestRecord> ReadAll(SingleInputGate gate, bool mutable)
    {
        if (mutable)
        {
            var mutableReader = new MutableRecordReader<TestRecord>(gate, []);
            for (var record = new TestRecord(); mutableReader.Next(record);)
            {
                yield return record;
            }
        }
        else
        {
            var reader = new RecordReader<TestRecord>(gate, []);
            while (reader.HasNext())
            {
                yield return reader.Next()!;
            }
        }
    }

    private sealed class RecordingListener : IEventListener<TaskEvent>
    {
        public List<TaskEvent> Events { get; } = [];

        public void OnEvent(TaskEvent @event) => Events.Add(@event);
    }

    private sealed class TestRecord(int producer, int number, byte[] content) : IIOReadableWritable
    {
        private byte[] _content = content;

        public TestRecord()
            : this(0, 0, [])
        {
        }

        public int Producer { get; private set; } = producer;

        public int Number { get; private set; } = number;

        public int Length => _content.Length;

        /// <summary>Whether the content is the one of a record that was created with
        /// <see cref="Create"/>.</summary>
        public bool IsComplete => _content.All(value => value == (byte)(Producer + Number + Length));

        public static TestRecord Create(Random random, int producer, int number)
        {
            byte[] content = new byte[random.Next(10) == 0 ? random.Next(2_000) : random.Next(200)];
            Array.Fill(content, (byte)(producer + number + content.Length));
            return new TestRecord(producer, number, content);
        }

        public void Write(IDataOutputView output)
        {
            output.WriteInt(Producer);
            output.WriteInt(Number);
            output.WriteInt(_content.Length);
            output.Write(_content);
        }

        public void Read(IDataInputView input)
        {
            Producer = input.ReadInt();
            Number = input.ReadInt();
            _content = new byte[input.ReadInt()];
            input.ReadFully(_content);
        }
    }

    private sealed class BrokenRecord : IIOReadableWritable
    {
        public void Write(IDataOutputView output) => output.WriteInt(1);

        public void Read(IDataInputView input) => input.ReadLong();
    }
}
