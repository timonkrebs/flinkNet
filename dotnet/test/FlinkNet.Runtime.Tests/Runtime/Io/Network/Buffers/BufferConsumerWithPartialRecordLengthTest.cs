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

using FlinkNet.Runtime.Io.Network.Buffers;
using Xunit;
using static FlinkNet.Tests.Runtime.Io.Network.Buffers.BufferBuilderTestUtils;

namespace FlinkNet.Tests.Runtime.Io.Network.Buffers;

/// <summary>Tests for <see cref="BufferConsumerWithPartialRecordLength"/>.</summary>
public class BufferConsumerWithPartialRecordLengthTest
{
    private const int BufferIntSize = 4;
    private const int BufferSize = BufferIntSize * sizeof(int);

    private readonly Queue<BufferConsumerWithPartialRecordLength> _buffers = new();
    private BufferBuilder? _builder;

    [Fact]
    public void PartialRecordTestCase()
    {
        WriteToBuffer(0, 1, 2, 3, 42);

        Assert.Equal(2, _buffers.Count);

        // buffer starts with a full record
        BufferConsumerWithPartialRecordLength consumer1 = _buffers.Dequeue();
        Assert.Equal(0, consumer1.PartialRecordLength);
        Assert.True(consumer1.CleanupPartialRecord());
        AssertContent(consumer1.Build(), FreeingBufferRecycler.Instance, 0, 1, 2, 3);

        // buffer starts with partial record, partial record ends within the buffer
        // skip the partial record, return an empty buffer
        BufferConsumerWithPartialRecordLength consumer2 = _buffers.Dequeue();
        Assert.True(consumer2.CleanupPartialRecord());
        Assert.Equal(0, consumer2.Build().ReadableBytes);
    }

    [Fact]
    public void PartialLongRecordSpanningBufferTestCase()
    {
        WriteToBuffer(0, 1, 2, 3, 4, 5, 6, 7, 42);
        WriteToBuffer(8, 9);

        TestLongRecord();
    }

    [Fact]
    public void PartialLongRecordEndsWithFullBufferTestCase()
    {
        WriteToBuffer(0, 1, 2, 3, 4, 5, 6, 42);
        WriteToBuffer(8, 9);

        TestLongRecord();
    }

    private void TestLongRecord()
    {
        Assert.Equal(3, _buffers.Count);
        _buffers.Dequeue();

        // long partial record spanning over the entire buffer, clean up not successful
        BufferConsumerWithPartialRecordLength consumer2 = _buffers.Dequeue();
        Assert.Equal(BufferSize, consumer2.PartialRecordLength);
        Assert.False(consumer2.CleanupPartialRecord());
        Assert.Equal(0, consumer2.Build().ReadableBytes);

        BufferConsumerWithPartialRecordLength consumer3 = _buffers.Dequeue();
        Assert.True(consumer3.CleanupPartialRecord());
        AssertContent(consumer3.Build(), FreeingBufferRecycler.Instance, 8, 9);
    }

    [Fact]
    public void ReadPositionNotAtTheBeginningOfTheBufferTestCase()
    {
        WriteToBuffer(0, 1, 2, 3, 42);

        Assert.Equal(2, _buffers.Count);
        _buffers.Dequeue();

        BufferConsumerWithPartialRecordLength consumer2 = _buffers.Dequeue();
        consumer2.Build();

        // read not start from the beginning of the buffer
        WriteToBuffer(8, 9);
        Assert.Equal(4, consumer2.PartialRecordLength);
        Assert.True(consumer2.CleanupPartialRecord());
        AssertContent(consumer2.Build(), FreeingBufferRecycler.Instance, 8, 9);
    }

    [Fact]
    public void InvalidLengths()
    {
        BufferConsumer consumer = CreateFilledUnfinishedBufferConsumer(4);

        // the length is unknown if data was written while an unaligned checkpoint was made
        Assert.Throws<InvalidOperationException>(
            () => new BufferConsumerWithPartialRecordLength(consumer, -1).CleanupPartialRecord());
        Assert.Throws<InvalidOperationException>(
            () => new BufferConsumerWithPartialRecordLength(consumer, 5).CleanupPartialRecord());
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new BufferConsumerWithPartialRecordLength(consumer, consumer.BufferSize + 1)
                .CleanupPartialRecord());
        Assert.Equal("Partial record length beyond max buffer capacity!", exception.Message);
    }

    private void WriteToBuffer(params int[] data)
    {
        ReadOnlySpan<byte> record = ToBytes(data);
        if (_builder is null)
        {
            _builder = CreateEmptyBufferBuilder(BufferSize);
            _buffers.Enqueue(
                new BufferConsumerWithPartialRecordLength(_builder.CreateBufferConsumerFromBeginning(), 0));
        }
        record = record[_builder.AppendAndCommit(record)..];

        while (record.Length > 0)
        {
            _builder.Finish();
            _builder = CreateEmptyBufferBuilder(BufferSize);
            int partialRecordBytes = _builder.AppendAndCommit(record);
            record = record[partialRecordBytes..];
            _buffers.Enqueue(
                new BufferConsumerWithPartialRecordLength(
                    _builder.CreateBufferConsumerFromBeginning(), partialRecordBytes));
        }

        if (_builder.IsFull)
        {
            _builder.Finish();
            _builder = null;
        }
    }
}
