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

using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Io.Network.Buffers;
using Xunit;
using static FlinkNet.Tests.Runtime.Io.Network.Buffers.BufferBuilderTestUtils;

namespace FlinkNet.Tests.Runtime.Io.Network.Buffers;

/// <summary>Tests for <see cref="BufferBuilder"/>.</summary>
public class BufferBuilderAndConsumerTest
{
    private const int BufferIntSize = 10;
    private const int BufferSize = BufferIntSize * sizeof(int);

    [Fact]
    public void ReferenceCounting()
    {
        BufferBuilder bufferBuilder = CreateEmptyBufferBuilder(BufferSize);
        BufferConsumer bufferConsumer = bufferBuilder.CreateBufferConsumer();

        Assert.Equal(3 * sizeof(int), bufferBuilder.AppendAndCommit(ToBytes(1, 2, 3)));

        bufferBuilder.Dispose();

        IBuffer buffer = bufferConsumer.Build();
        Assert.False(buffer.IsRecycled);
        buffer.RecycleBuffer();
        Assert.False(buffer.IsRecycled);
        bufferConsumer.Dispose();
        Assert.True(buffer.IsRecycled);
    }

    [Fact]
    public void Append()
    {
        BufferBuilder bufferBuilder = CreateEmptyBufferBuilder(BufferSize);
        BufferConsumer bufferConsumer = bufferBuilder.CreateBufferConsumer();
        int[] intsToWrite = [0, 1, 2, 3, 42];
        byte[] bytesToWrite = ToBytes(intsToWrite);

        Assert.Equal(bytesToWrite.Length, bufferBuilder.AppendAndCommit(bytesToWrite));

        Assert.False(bufferBuilder.IsFull);
        AssertContent(bufferConsumer, intsToWrite);
    }

    [Fact]
    public void MultipleAppends()
    {
        BufferBuilder bufferBuilder = CreateEmptyBufferBuilder(BufferSize);
        BufferConsumer bufferConsumer = bufferBuilder.CreateBufferConsumer();

        bufferBuilder.AppendAndCommit(ToBytes(0, 1));
        bufferBuilder.AppendAndCommit(ToBytes(2));
        bufferBuilder.AppendAndCommit(ToBytes(3, 42));

        AssertContent(bufferConsumer, 0, 1, 2, 3, 42);
    }

    [Fact]
    public void MultipleNotCommittedAppends()
    {
        BufferBuilder bufferBuilder = CreateEmptyBufferBuilder(BufferSize);
        BufferConsumer bufferConsumer = bufferBuilder.CreateBufferConsumer();

        bufferBuilder.Append(ToBytes(0, 1));
        bufferBuilder.Append(ToBytes(2));
        bufferBuilder.Append(ToBytes(3, 42));

        AssertContent(bufferConsumer);

        bufferBuilder.Commit();

        AssertContent(bufferConsumer, 0, 1, 2, 3, 42);
    }

    [Fact]
    public void AppendOverSize()
    {
        BufferBuilder bufferBuilder = CreateEmptyBufferBuilder(BufferSize);
        BufferConsumer bufferConsumer = bufferBuilder.CreateBufferConsumer();
        byte[] bytesToWrite = ToBytes(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 42);

        int written = bufferBuilder.AppendAndCommit(bytesToWrite);
        Assert.Equal(BufferSize, written);
        Assert.True(bufferBuilder.IsFull);
        AssertContent(bufferConsumer, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9);

        bufferBuilder = CreateEmptyBufferBuilder(BufferSize);
        bufferConsumer = bufferBuilder.CreateBufferConsumer();
        Assert.Equal(sizeof(int), bufferBuilder.AppendAndCommit(bytesToWrite.AsSpan(written)));

        Assert.False(bufferBuilder.IsFull);
        AssertContent(bufferConsumer, 42);
    }

    [Fact]
    public void CreatingBufferConsumerTwice()
    {
        BufferBuilder bufferBuilder = CreateEmptyBufferBuilder(BufferSize);
        bufferBuilder.CreateBufferConsumer();

        Assert.Throws<InvalidOperationException>(bufferBuilder.CreateBufferConsumer);
        Assert.Throws<InvalidOperationException>(bufferBuilder.CreateBufferConsumerFromBeginning);
    }

    [Fact]
    public void Copy()
    {
        BufferBuilder bufferBuilder = CreateEmptyBufferBuilder(BufferSize);
        BufferConsumer bufferConsumer1 = bufferBuilder.CreateBufferConsumer();

        bufferBuilder.AppendAndCommit(ToBytes(0, 1));

        BufferConsumer bufferConsumer2 = bufferConsumer1.Copy();

        bufferBuilder.AppendAndCommit(ToBytes(2));

        AssertContent(bufferConsumer1, 0, 1, 2);
        AssertContent(bufferConsumer2, 0, 1, 2);

        BufferConsumer bufferConsumer3 = bufferConsumer1.Copy();

        bufferBuilder.AppendAndCommit(ToBytes(3, 42));

        BufferConsumer bufferConsumer4 = bufferConsumer1.Copy();

        AssertContent(bufferConsumer1, 3, 42);
        AssertContent(bufferConsumer2, 3, 42);
        AssertContent(bufferConsumer3, 3, 42);
        AssertContent(bufferConsumer4, 3, 42);
    }

    [Fact]
    public void BuildEmptyBuffer()
    {
        using BufferBuilder bufferBuilder = CreateEmptyBufferBuilder(BufferSize);
        IBuffer buffer = BuildSingleBuffer(bufferBuilder);
        Assert.Equal(0, buffer.Size);
        AssertContent(buffer, FreeingBufferRecycler.Instance);
    }

    [Fact]
    public void BuildingBufferMultipleTimes()
    {
        using BufferBuilder bufferBuilder = CreateEmptyBufferBuilder(BufferSize);
        using BufferConsumer bufferConsumer = bufferBuilder.CreateBufferConsumer();

        bufferBuilder.AppendAndCommit(ToBytes(0, 1));
        bufferBuilder.AppendAndCommit(ToBytes(2));

        AssertContent(bufferConsumer, 0, 1, 2);

        bufferBuilder.AppendAndCommit(ToBytes(3, 42));
        bufferBuilder.AppendAndCommit(ToBytes(44));

        AssertContent(bufferConsumer, 3, 42, 44);

        var originalValues = new List<int>();
        while (!bufferBuilder.IsFull)
        {
            bufferBuilder.AppendAndCommit(ToBytes(1337));
            originalValues.Add(1337);
        }

        AssertContent(bufferConsumer, originalValues.ToArray());
    }

    [Fact]
    public void EmptyIsFinished() => TestIsFinished(0);

    [Fact]
    public void PartiallyFullIsFinished() => TestIsFinished(BufferIntSize / 2);

    [Fact]
    public void FullIsFinished() => TestIsFinished(BufferIntSize);

    [Fact]
    public void TestWritableBytes()
    {
        BufferBuilder bufferBuilder = CreateEmptyBufferBuilder(BufferSize);
        Assert.Equal(bufferBuilder.MaxCapacity, bufferBuilder.WritableBytes);

        byte[] bytes = ToBytes(1, 2, 3);
        bufferBuilder.Append(bytes);

        Assert.Equal(bufferBuilder.MaxCapacity - bytes.Length, bufferBuilder.WritableBytes);
        Assert.Equal(bufferBuilder.MaxCapacity - bytes.Length, bufferBuilder.WritableBytes);
    }

    [Fact]
    public void TestWritableBytesWhenFull()
    {
        BufferBuilder bufferBuilder = CreateEmptyBufferBuilder(BufferSize);
        bufferBuilder.Append(ToBytes(new int[bufferBuilder.MaxCapacity]));
        Assert.Equal(0, bufferBuilder.WritableBytes);
    }

    [Fact]
    public void RecycleWithoutConsumer()
    {
        // given: Recycler with the counter of recycle invocation.
        var recycler = new CountedRecycler();
        var bufferBuilder = new BufferBuilder(
            MemorySegmentFactory.AllocateUnpooledSegment(BufferSize), recycler);

        // when: Invoke the recycle.
        bufferBuilder.Dispose();

        // then: Recycling successfully finished.
        Assert.Equal(1, recycler.RecycleInvocationCounter);
    }

    [Fact]
    public void RecycleConsumerAndBufferBuilder()
    {
        // given: Recycler with the counter of recycling invocation.
        var recycler = new CountedRecycler();
        var bufferBuilder = new BufferBuilder(
            MemorySegmentFactory.AllocateUnpooledSegment(BufferSize), recycler);

        // and: One buffer consumer.
        BufferConsumer bufferConsumer = bufferBuilder.CreateBufferConsumer();

        // when: Invoke the recycle of BufferBuilder.
        bufferBuilder.Dispose();

        // then: Nothing happened because BufferBuilder has already consumer.
        Assert.Equal(0, recycler.RecycleInvocationCounter);

        // when: Close the consumer.
        bufferConsumer.Dispose();

        // then: Recycling successfully finished.
        Assert.Equal(1, recycler.RecycleInvocationCounter);

        // Closing the consumer again must not recycle the buffer again.
        bufferConsumer.Dispose();
        Assert.Equal(1, recycler.RecycleInvocationCounter);
    }

    [Fact]
    public void TrimToAvailableSize()
    {
        BufferBuilder bufferBuilder = CreateEmptyBufferBuilder(BufferSize);
        Assert.Equal(BufferSize, bufferBuilder.MaxCapacity);

        bufferBuilder.Trim(BufferSize / 2);
        Assert.Equal(BufferSize / 2, bufferBuilder.MaxCapacity);

        bufferBuilder.Trim(0);
        Assert.Equal(0, bufferBuilder.MaxCapacity);
    }

    [Fact]
    public void TrimToNegativeSize()
    {
        BufferBuilder bufferBuilder = CreateEmptyBufferBuilder(BufferSize);
        Assert.Equal(BufferSize, bufferBuilder.MaxCapacity);

        bufferBuilder.Trim(-1);
        Assert.Equal(0, bufferBuilder.MaxCapacity);
    }

    [Fact]
    public void TrimToSizeLessThanWritten()
    {
        BufferBuilder bufferBuilder = CreateEmptyBufferBuilder(BufferSize);
        Assert.Equal(BufferSize, bufferBuilder.MaxCapacity);

        bufferBuilder.Append(ToBytes(1, 2, 3));

        bufferBuilder.Trim(4);
        // Should be minimum possible size = 3 * int == 12.
        Assert.Equal(12, bufferBuilder.MaxCapacity);
    }

    [Fact]
    public void TrimToSizeGreaterThanMax()
    {
        BufferBuilder bufferBuilder = CreateEmptyBufferBuilder(BufferSize);
        Assert.Equal(BufferSize, bufferBuilder.MaxCapacity);

        bufferBuilder.Trim(BufferSize + 1);
        Assert.Equal(BufferSize, bufferBuilder.MaxCapacity);
    }

    // ---------------------------------------------------------------------------------------------
    // Not in Java
    // ---------------------------------------------------------------------------------------------

    [Fact]
    public void AppendAfterFinish()
    {
        BufferBuilder bufferBuilder = CreateEmptyBufferBuilder(BufferSize);
        bufferBuilder.AppendAndCommit(ToBytes(1));
        bufferBuilder.Finish();

        Assert.Throws<InvalidOperationException>(() => bufferBuilder.Append(ToBytes(2)));
        Assert.Equal(sizeof(int), bufferBuilder.CommittedBytes);
    }

    [Fact]
    public void ChangeDataType()
    {
        BufferBuilder bufferBuilder = CreateEmptyBufferBuilder(BufferSize);
        BufferConsumer bufferConsumer = bufferBuilder.CreateBufferConsumer();
        Assert.Equal(BufferDataType.DataBuffer, bufferBuilder.DataType);

        bufferBuilder.DataType = BufferDataType.DataBufferWithClearEnd;

        Assert.Equal(BufferDataType.DataBufferWithClearEnd, bufferBuilder.DataType);
        Assert.Equal(BufferDataType.DataBufferWithClearEnd, bufferConsumer.DataType);
        Assert.Equal(BufferDataType.DataBufferWithClearEnd, bufferConsumer.Build().DataType);
    }

    [Fact]
    public void ConsumerOfStaticContent()
    {
        var buffer = new NetworkBuffer(
            MemorySegmentFactory.Wrap(ToBytes(1, 2, 3)), FreeingBufferRecycler.Instance);

        // nobody would ever finish this buffer
        Assert.Throws<InvalidOperationException>(() => new BufferConsumer(buffer, 0));

        var bufferConsumer = new BufferConsumer(buffer, 2 * sizeof(int));
        Assert.True(bufferConsumer.IsFinished);
        Assert.True(bufferConsumer.IsDataAvailable);
        AssertContent(bufferConsumer.Build(), FreeingBufferRecycler.Instance, 1, 2);
        Assert.False(bufferConsumer.IsDataAvailable);
    }

    [Fact]
    public void ReaderPositionAfterWriterPosition()
    {
        BufferBuilder bufferBuilder = CreateEmptyBufferBuilder(BufferSize);
        BufferConsumer bufferConsumer = bufferBuilder.CreateBufferConsumer();
        bufferBuilder.AppendAndCommit(ToBytes(1, 2));

        AssertContent(bufferConsumer.CopyWithReaderPosition(sizeof(int)), 2);
        AssertContent(bufferConsumer.CopyWithReaderPosition(2 * sizeof(int)));
        Assert.Throws<ArgumentException>(
            () => bufferConsumer.CopyWithReaderPosition((2 * sizeof(int)) + 1));
    }

    [Fact]
    public void Skip()
    {
        BufferBuilder bufferBuilder = CreateEmptyBufferBuilder(BufferSize);
        BufferConsumer bufferConsumer = bufferBuilder.CreateBufferConsumer();
        bufferBuilder.AppendAndCommit(ToBytes(1, 2, 3));

        bufferConsumer.Skip(sizeof(int));
        bufferConsumer.Skip(sizeof(int));
        Assert.True(bufferConsumer.IsDataAvailable);
        Assert.Throws<InvalidOperationException>(() => bufferConsumer.Skip(sizeof(int) + 1));
        AssertContent(bufferConsumer, 3);

        bufferBuilder.AppendAndCommit(ToBytes(4));
        bufferConsumer.Skip(sizeof(int));
        Assert.False(bufferConsumer.IsDataAvailable);
    }

    [Fact]
    public void ToDebugStringReleasesItsCopy()
    {
        var recycler = new CountedRecycler();
        var bufferBuilder = new BufferBuilder(
            MemorySegmentFactory.AllocateUnpooledSegment(BufferSize), recycler);
        BufferConsumer bufferConsumer = bufferBuilder.CreateBufferConsumer();
        bufferBuilder.AppendAndCommit(ToBytes(1));

        Assert.Contains("size=4", bufferConsumer.ToDebugString(includeHash: false));
        Assert.True(bufferConsumer.IsDataAvailable);

        bufferConsumer.Dispose();
        bufferBuilder.Dispose();
        Assert.Equal(1, recycler.RecycleInvocationCounter);
    }

    private static void TestIsFinished(int writes)
    {
        BufferBuilder bufferBuilder = CreateEmptyBufferBuilder(BufferSize);
        BufferConsumer bufferConsumer = bufferBuilder.CreateBufferConsumer();

        for (int i = 0; i < writes; i++)
        {
            Assert.Equal(sizeof(int), bufferBuilder.AppendAndCommit(ToBytes(42)));
        }
        int expectedWrittenBytes = writes * sizeof(int);

        Assert.False(bufferBuilder.IsFinished);
        Assert.False(bufferConsumer.IsFinished);
        Assert.Equal(0, bufferConsumer.WrittenBytes);

        bufferConsumer.Build();
        Assert.False(bufferBuilder.IsFinished);
        Assert.False(bufferConsumer.IsFinished);
        Assert.Equal(expectedWrittenBytes, bufferConsumer.WrittenBytes);

        int actualWrittenBytes = bufferBuilder.Finish();
        Assert.Equal(expectedWrittenBytes, actualWrittenBytes);
        Assert.True(bufferBuilder.IsFinished);
        Assert.False(bufferConsumer.IsFinished);
        Assert.Equal(expectedWrittenBytes, bufferConsumer.WrittenBytes);

        actualWrittenBytes = bufferBuilder.Finish();
        Assert.Equal(expectedWrittenBytes, actualWrittenBytes);
        Assert.True(bufferBuilder.IsFinished);
        Assert.False(bufferConsumer.IsFinished);
        Assert.Equal(expectedWrittenBytes, bufferConsumer.WrittenBytes);

        Assert.Equal(0, bufferConsumer.Build().Size);
        Assert.True(bufferBuilder.IsFinished);
        Assert.True(bufferConsumer.IsFinished);
    }

    private sealed class CountedRecycler : IBufferRecycler
    {
        public int RecycleInvocationCounter { get; private set; }

        public void Recycle(MemorySegment memorySegment)
        {
            RecycleInvocationCounter++;
            memorySegment.Free();
        }
    }
}
