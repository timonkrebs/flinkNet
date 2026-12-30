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

namespace FlinkNet.Tests.Runtime.Io.Network.Buffers;

/// <summary>Tests for the <see cref="NetworkBuffer"/> class. Java's tests of Netty's <c>ByteBuf</c> do not
/// apply to the port.</summary>
public class NetworkBufferTest
{
    /// <summary>Creates a new buffer for testing.</summary>
    /// <param name="isBuffer">whether the buffer should represent data (true) or an event (false)</param>
    /// <param name="capacity">the capacity of the underlying memory segment</param>
    /// <param name="recycler">the buffer recycler to use</param>
    private static NetworkBuffer NewBuffer(
        bool isBuffer = true, int capacity = 1024, IBufferRecycler? recycler = null)
    {
        var buffer = new NetworkBuffer(
            MemorySegmentFactory.AllocateUnpooledSegment(capacity),
            recycler ?? FreeingBufferRecycler.Instance,
            isBuffer ? BufferDataType.DataBuffer : BufferDataType.EventBuffer);

        Assert.Equal(0, buffer.ReaderIndex);
        Assert.Equal(0, buffer.Size);
        return buffer;
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestIsBuffer(bool isBuffer) => Assert.Equal(isBuffer, NewBuffer(isBuffer).IsBuffer);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestTagAsEvent(bool isBuffer)
    {
        NetworkBuffer buffer = NewBuffer(isBuffer);
        buffer.DataType = BufferDataType.EventBuffer;
        Assert.False(buffer.IsBuffer);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestGetMemorySegment(bool isBuffer)
    {
        MemorySegment segment = MemorySegmentFactory.AllocateUnpooledSegment(1024);
        BufferDataType dataType = isBuffer ? BufferDataType.DataBuffer : BufferDataType.EventBuffer;
        var buffer = new NetworkBuffer(segment, FreeingBufferRecycler.Instance, dataType);

        Assert.Same(segment, buffer.MemorySegment);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestGetRecycler(bool isBuffer)
    {
        var recycler = new TestRecycler();
        NetworkBuffer buffer = NewBuffer(isBuffer, recycler: recycler);

        Assert.Same(recycler, buffer.Recycler);
    }

    /// <summary>Tests that <see cref="NetworkBuffer.RecycleBuffer"/> and
    /// <see cref="NetworkBuffer.IsRecycled"/> are coupled and are also consistent with
    /// <see cref="NetworkBuffer.ReferenceCount"/>.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestRecycleBuffer(bool isBuffer)
    {
        NetworkBuffer buffer = NewBuffer(isBuffer);

        Assert.False(buffer.IsRecycled);

        buffer.RecycleBuffer();

        Assert.True(buffer.IsRecycled);
        Assert.Equal(0, buffer.ReferenceCount);
    }

    /// <summary>Tests that <see cref="NetworkBuffer.RetainBuffer"/> and
    /// <see cref="NetworkBuffer.IsRecycled"/> are coupled and are also consistent with
    /// <see cref="NetworkBuffer.ReferenceCount"/>.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestRetainBuffer(bool isBuffer)
    {
        NetworkBuffer buffer = NewBuffer(isBuffer);

        Assert.False(buffer.IsRecycled);

        buffer.RetainBuffer();

        Assert.False(buffer.IsRecycled);
        Assert.Equal(2, buffer.ReferenceCount);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestCreateSlice1(bool isBuffer)
    {
        NetworkBuffer buffer = NewBuffer(isBuffer);
        buffer.Size = 10; // fake some data
        ReadOnlySlicedNetworkBuffer slice = buffer.ReadOnlySlice();

        Assert.Equal(0, slice.ReaderIndex);
        Assert.Equal(10, slice.Size);
        Assert.Equal(isBuffer, slice.IsBuffer);

        // slice indices should be independent:
        buffer.Size = 8;
        buffer.ReaderIndex = 2;
        Assert.Equal(0, slice.ReaderIndex);
        Assert.Equal(10, slice.Size);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestCreateSlice2(bool isBuffer)
    {
        NetworkBuffer buffer = NewBuffer(isBuffer);
        buffer.Size = 2; // fake some data
        ReadOnlySlicedNetworkBuffer slice = buffer.ReadOnlySlice(1, 10);

        Assert.Equal(0, slice.ReaderIndex);
        Assert.Equal(10, slice.Size);
        Assert.Equal(isBuffer, slice.IsBuffer);

        // slice indices should be independent:
        buffer.Size = 8;
        buffer.ReaderIndex = 2;
        Assert.Equal(0, slice.ReaderIndex);
        Assert.Equal(10, slice.Size);
    }

    [Fact]
    public void TestGetMaxCapacity()
    {
        NetworkBuffer buffer = NewBuffer(capacity: 512);
        Assert.Equal(512, buffer.MaxCapacity);
        Assert.Equal(512, buffer.MemorySegment.Size);
    }

    /// <summary>Tests that <see cref="NetworkBuffer.ReaderIndex"/> keeps its value and stays within
    /// bounds.</summary>
    [Fact]
    public void TestGetSetReaderIndex()
    {
        NetworkBuffer buffer = NewBuffer();
        Assert.Throws<IndexOutOfRangeException>(() => buffer.ReaderIndex = 1);

        // fake some data
        buffer.Size = 100;
        Assert.Equal(0, buffer.ReaderIndex);
        buffer.ReaderIndex = 1;
        Assert.Equal(1, buffer.ReaderIndex);

        buffer.ReaderIndex = 100;
        Assert.Throws<IndexOutOfRangeException>(() => buffer.ReaderIndex = 101);
        Assert.Throws<IndexOutOfRangeException>(() => buffer.ReaderIndex = -1);
        Assert.Equal(100, buffer.ReaderIndex);
    }

    [Fact]
    public void TestSetGetSize()
    {
        NetworkBuffer buffer = NewBuffer();

        buffer.Size = 10;
        Assert.Equal(10, buffer.Size);
        Assert.Equal(0, buffer.ReaderIndex); // independent

        buffer.ReaderIndex = 5;
        var exception = Assert.Throws<IndexOutOfRangeException>(() => buffer.Size = 4);
        Assert.Equal(
            "readerIndex: 5, writerIndex: 4 (expected: 0 <= readerIndex <= writerIndex <= capacity(1024))",
            exception.Message);
        Assert.Throws<IndexOutOfRangeException>(() => buffer.Size = 1025);
        Assert.Equal(10, buffer.Size);
    }

    [Fact]
    public void TestReadableBytes()
    {
        NetworkBuffer buffer = NewBuffer();

        Assert.Equal(0, buffer.ReadableBytes);
        buffer.Size = 10;
        Assert.Equal(10, buffer.ReadableBytes);
        buffer.ReaderIndex = 2;
        Assert.Equal(8, buffer.ReadableBytes);
        buffer.ReaderIndex = 10;
        Assert.Equal(0, buffer.ReadableBytes);
    }

    [Fact]
    public void TestGetReadableSpan()
    {
        NetworkBuffer buffer = NewBuffer();
        Assert.Equal(0, buffer.GetReadableSpan().Length);

        for (int i = 0; i < 20; i++)
        {
            buffer.MemorySegment.Put(i, (byte)i);
        }
        buffer.Size = 5;
        buffer.ReaderIndex = 2;

        Assert.Equal([2, 3, 4], buffer.GetReadableSpan().ToArray());

        // the indexes of the buffer do not matter here
        Assert.Equal([1, 2, 3, 4, 5, 6], buffer.GetSpan(1, 6).ToArray());
        Assert.Equal(2, buffer.ReaderIndex);
        Assert.Equal(5, buffer.Size);
    }

    [Theory]
    [InlineData(-1, 1)]
    [InlineData(0, 1025)]
    [InlineData(1024, 1)]
    [InlineData(0, -1)]
    [InlineData(1, int.MaxValue)]
    public void TestBounds(int index, int length)
    {
        NetworkBuffer buffer = NewBuffer();
        Assert.Throws<IndexOutOfRangeException>(() => buffer.GetSpan(index, length).ToArray());
        Assert.Throws<IndexOutOfRangeException>(() => buffer.ReadOnlySlice(index, length));

        buffer.Size = 1024;
        ReadOnlySlicedNetworkBuffer slice = buffer.ReadOnlySlice();
        Assert.Throws<IndexOutOfRangeException>(() => slice.GetSpan(index, length).ToArray());
        Assert.Throws<IndexOutOfRangeException>(() => slice.ReadOnlySlice(index, length));
    }

    /// <summary>A buffer that has been recycled may already belong to someone else.</summary>
    [Fact]
    public void TestUseAfterRecycle()
    {
        var recycler = new TestRecycler();
        NetworkBuffer buffer = NewBuffer(recycler: recycler);
        buffer.Size = 10;
        ReadOnlySlicedNetworkBuffer slice = buffer.ReadOnlySlice();
        buffer.RecycleBuffer();

        foreach (IBuffer recycled in new IBuffer[] { buffer, slice })
        {
            Assert.Throws<InvalidOperationException>(recycled.RecycleBuffer);
            Assert.Throws<InvalidOperationException>(recycled.RetainBuffer);
            Assert.Throws<InvalidOperationException>(() => recycled.MemorySegment);
            Assert.Throws<InvalidOperationException>(() => recycled.GetReadableSpan().ToArray());
        }
        Assert.Equal(1, recycler.Count);
        Assert.Equal(0, buffer.ReferenceCount);
    }

    /// <summary>The buffer must be recycled once, no matter in which order the threads release it.</summary>
    [Fact]
    public void TestConcurrentRecycle()
    {
        var recycler = new TestRecycler();
        for (int round = 0; round < 1000; round++)
        {
            NetworkBuffer buffer = NewBuffer(capacity: 1, recycler: recycler);
            Parallel.For(0, 4, _ => buffer.RetainBuffer());
            Assert.Equal(5, buffer.ReferenceCount);
            Parallel.For(0, 5, _ => buffer.RecycleBuffer());
            Assert.Equal(round + 1, recycler.Count);
        }
    }

    [Fact]
    public void TestSliceOfCompressedBuffer()
    {
        var buffer = new NetworkBuffer(
            MemorySegmentFactory.AllocateUnpooledSegment(16),
            FreeingBufferRecycler.Instance,
            BufferDataType.DataBuffer,
            8,
            isCompressed: true);

        ReadOnlySlicedNetworkBuffer slice = buffer.ReadOnlySlice();
        Assert.True(slice.IsCompressed);
        Assert.True(slice.ReadOnlySlice().IsCompressed);

        Assert.Throws<InvalidOperationException>(() => buffer.ReadOnlySlice(0, 4));
        Assert.Throws<InvalidOperationException>(() => slice.ReadOnlySlice(0, 4));
    }

    [Fact]
    public void TestToDebugString()
    {
        IBuffer buffer = BufferBuilderTestUtils.BuildBufferWithAscendingInts(16, 2, 250);
        Assert.Equal("Buffer{cnt=1, size=8}", buffer.ToDebugString(false));

        // the hash code of Java's Arrays.hashCode(new byte[] {-6, 0, 0, 0, -5, 0, 0, 0})
        Assert.Equal("Buffer{cnt=1, size=8, hash=620436460}", buffer.ToDebugString(true));
    }

    [Fact]
    public void TestFreeingRecycler()
    {
        MemorySegment segment = MemorySegmentFactory.AllocateUnpooledSegment(16);
        new NetworkBuffer(segment, FreeingBufferRecycler.Instance).RecycleBuffer();
        Assert.True(segment.IsFreed);
    }

    /// <summary>Counts the recycled segments. It doesn't free them, like the pools.</summary>
    private sealed class TestRecycler : IBufferRecycler
    {
        private int _count;

        public int Count => _count;

        public void Recycle(MemorySegment memorySegment) => Interlocked.Increment(ref _count);
    }
}
