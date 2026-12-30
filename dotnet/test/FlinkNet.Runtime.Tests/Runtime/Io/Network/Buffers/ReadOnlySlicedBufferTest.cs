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

/// <summary>Tests for <see cref="ReadOnlySlicedNetworkBuffer"/>.</summary>
public class ReadOnlySlicedBufferTest
{
    private const int BufferSize = 1024;
    private const int DataSize = 10;

    private readonly NetworkBuffer _buffer;

    public ReadOnlySlicedBufferTest()
    {
        MemorySegment segment = MemorySegmentFactory.AllocateUnpooledSegment(BufferSize);
        for (int i = 0; i < DataSize; ++i)
        {
            segment.Put(i, (byte)i);
        }
        _buffer = new NetworkBuffer(
            segment, FreeingBufferRecycler.Instance, BufferDataType.DataBuffer, DataSize);
    }

    [Fact]
    public void TestForwardsIsBuffer()
    {
        Assert.True(_buffer.ReadOnlySlice().IsBuffer);
        Assert.True(_buffer.ReadOnlySlice(1, 2).IsBuffer);

        var eventBuffer = new NetworkBuffer(
            MemorySegmentFactory.AllocateUnpooledSegment(4),
            FreeingBufferRecycler.Instance,
            BufferDataType.EndOfPartition,
            4);
        Assert.False(eventBuffer.ReadOnlySlice().IsBuffer);
        Assert.False(eventBuffer.ReadOnlySlice(1, 2).IsBuffer);
    }

    [Fact]
    public void TestSetDataType1()
    {
        ReadOnlySlicedNetworkBuffer readOnlyBuffer = _buffer.ReadOnlySlice();
        readOnlyBuffer.DataType = BufferDataType.EventBuffer;
        Assert.Equal(BufferDataType.EventBuffer, readOnlyBuffer.DataType);
    }

    [Fact]
    public void TestSetDataType2()
    {
        ReadOnlySlicedNetworkBuffer readOnlyBuffer = _buffer.ReadOnlySlice(1, 2);
        readOnlyBuffer.DataType = BufferDataType.EventBuffer;
        Assert.Equal(BufferDataType.EventBuffer, readOnlyBuffer.DataType);
        Assert.NotEqual(BufferDataType.EventBuffer, _buffer.ReadOnlySlice(1, 2).DataType);
    }

    [Fact]
    public void TestForwardsGetMemorySegment()
    {
        Assert.Same(_buffer.MemorySegment, _buffer.ReadOnlySlice().MemorySegment);
        Assert.Same(_buffer.MemorySegment, _buffer.ReadOnlySlice(1, 2).MemorySegment);
    }

    [Fact]
    public void TestForwardsGetRecycler()
    {
        Assert.Same(_buffer.Recycler, _buffer.ReadOnlySlice().Recycler);
        Assert.Same(_buffer.Recycler, _buffer.ReadOnlySlice(1, 2).Recycler);

        _buffer.ReadOnlySlice().Recycler = DummyBufferRecycler.Instance;
        Assert.Same(DummyBufferRecycler.Instance, _buffer.Recycler);
    }

    /// <summary>Tests forwarding of both <see cref="ReadOnlySlicedNetworkBuffer.RecycleBuffer"/> and
    /// <see cref="ReadOnlySlicedNetworkBuffer.IsRecycled"/>.</summary>
    [Fact]
    public void TestForwardsRecycleBuffer1() => TestForwardsRecycleBuffer(_buffer.ReadOnlySlice());

    /// <inheritdoc cref="TestForwardsRecycleBuffer1"/>
    [Fact]
    public void TestForwardsRecycleBuffer2() => TestForwardsRecycleBuffer(_buffer.ReadOnlySlice(1, 2));

    private void TestForwardsRecycleBuffer(ReadOnlySlicedNetworkBuffer slice)
    {
        Assert.False(slice.IsRecycled);
        slice.RecycleBuffer();
        Assert.True(slice.IsRecycled);
        Assert.True(_buffer.IsRecycled);
    }

    /// <summary>Tests forwarding of both <see cref="ReadOnlySlicedNetworkBuffer.RetainBuffer"/> and
    /// <see cref="ReadOnlySlicedNetworkBuffer.ReferenceCount"/>.</summary>
    [Fact]
    public void TestForwardsRetainBuffer1() => TestForwardsRetainBuffer(_buffer.ReadOnlySlice());

    /// <inheritdoc cref="TestForwardsRetainBuffer1"/>
    [Fact]
    public void TestForwardsRetainBuffer2() => TestForwardsRetainBuffer(_buffer.ReadOnlySlice(1, 2));

    private void TestForwardsRetainBuffer(ReadOnlySlicedNetworkBuffer slice)
    {
        Assert.Equal(1, slice.ReferenceCount);
        Assert.Same(slice, slice.RetainBuffer());
        Assert.Equal(2, slice.ReferenceCount);
        Assert.Equal(2, _buffer.ReferenceCount);
    }

    [Fact]
    public void TestCreateSlice1()
    {
        _buffer.ReaderIndex++; // so that we do not start at position 0
        ReadOnlySlicedNetworkBuffer slice1 = _buffer.ReadOnlySlice();
        _buffer.ReaderIndex++; // should not influence the second slice at all
        ReadOnlySlicedNetworkBuffer slice2 = slice1.ReadOnlySlice();

        Assert.Same(slice1.MemorySegment, slice2.MemorySegment);
        Assert.Equal(1, slice1.MemorySegmentOffset);
        Assert.Equal(1, slice2.MemorySegmentOffset);

        AssertReadableBytes(slice1, 1, 2, 3, 4, 5, 6, 7, 8, 9);
        AssertReadableBytes(slice2, 1, 2, 3, 4, 5, 6, 7, 8, 9);
    }

    [Fact]
    public void TestCreateSlice2()
    {
        _buffer.ReaderIndex++; // so that we do not start at position 0
        ReadOnlySlicedNetworkBuffer slice1 = _buffer.ReadOnlySlice();
        _buffer.ReaderIndex++; // should not influence the second slice at all
        ReadOnlySlicedNetworkBuffer slice2 = slice1.ReadOnlySlice(1, 2);

        Assert.Same(slice1.MemorySegment, slice2.MemorySegment);
        Assert.Equal(1, slice1.MemorySegmentOffset);
        Assert.Equal(2, slice2.MemorySegmentOffset);

        AssertReadableBytes(slice1, 1, 2, 3, 4, 5, 6, 7, 8, 9);
        AssertReadableBytes(slice2, 2, 3);
    }

    [Fact]
    public void TestCreateSlice3()
    {
        ReadOnlySlicedNetworkBuffer slice1 = _buffer.ReadOnlySlice(1, 2);
        _buffer.ReaderIndex++; // should not influence the second slice at all
        ReadOnlySlicedNetworkBuffer slice2 = slice1.ReadOnlySlice();

        Assert.Same(slice1.MemorySegment, slice2.MemorySegment);
        Assert.Equal(1, slice1.MemorySegmentOffset);
        Assert.Equal(1, slice2.MemorySegmentOffset);

        AssertReadableBytes(slice1, 1, 2);
        AssertReadableBytes(slice2, 1, 2);
    }

    [Fact]
    public void TestCreateSlice4()
    {
        ReadOnlySlicedNetworkBuffer slice1 = _buffer.ReadOnlySlice(1, 5);
        _buffer.ReaderIndex++; // should not influence the second slice at all
        ReadOnlySlicedNetworkBuffer slice2 = slice1.ReadOnlySlice(1, 2);

        Assert.Same(slice1.MemorySegment, slice2.MemorySegment);
        Assert.Equal(1, slice1.MemorySegmentOffset);
        Assert.Equal(2, slice2.MemorySegmentOffset);

        AssertReadableBytes(slice1, 1, 2, 3, 4, 5);
        AssertReadableBytes(slice2, 2, 3);
    }

    /// <summary>A slice starts at the reader index of the slice that it comes from.</summary>
    [Fact]
    public void TestCreateSliceOfReadSlice()
    {
        ReadOnlySlicedNetworkBuffer slice1 = _buffer.ReadOnlySlice(2, 6);
        slice1.ReaderIndex = 3;
        ReadOnlySlicedNetworkBuffer slice2 = slice1.ReadOnlySlice();

        Assert.Equal(5, slice2.MemorySegmentOffset);
        AssertReadableBytes(slice1, 5, 6, 7);
        AssertReadableBytes(slice2, 5, 6, 7);
    }

    [Fact]
    public void TestGetMaxCapacity()
    {
        Assert.Equal(DataSize, _buffer.ReadOnlySlice().MaxCapacity);
        Assert.Equal(2, _buffer.ReadOnlySlice(1, 2).MaxCapacity);
    }

    /// <summary>Tests the independence of the reader index.</summary>
    [Fact]
    public void TestGetSetReaderIndex1() => TestGetSetReaderIndex(_buffer.ReadOnlySlice());

    /// <inheritdoc cref="TestGetSetReaderIndex1"/>
    [Fact]
    public void TestGetSetReaderIndex2() => TestGetSetReaderIndex(_buffer.ReadOnlySlice(1, 2));

    private void TestGetSetReaderIndex(ReadOnlySlicedNetworkBuffer slice)
    {
        Assert.Equal(0, _buffer.ReaderIndex);
        Assert.Equal(0, slice.ReaderIndex);
        slice.ReaderIndex = 1;
        Assert.Equal(0, _buffer.ReaderIndex);
        Assert.Equal(1, slice.ReaderIndex);
        Assert.Throws<IndexOutOfRangeException>(() => slice.ReaderIndex = slice.Size + 1);
    }

    /// <summary>Tests the independence of the writer index.</summary>
    [Fact]
    public void TestGetSetSize1() => TestGetSetSize(_buffer.ReadOnlySlice(), DataSize);

    /// <inheritdoc cref="TestGetSetSize1"/>
    [Fact]
    public void TestGetSetSize2() => TestGetSetSize(_buffer.ReadOnlySlice(1, 2), 2);

    private void TestGetSetSize(ReadOnlySlicedNetworkBuffer slice, int sliceSize)
    {
        Assert.Equal(DataSize, _buffer.Size);
        Assert.Equal(sliceSize, slice.Size);
        _buffer.Size = DataSize + 1;
        Assert.Equal(DataSize + 1, _buffer.Size);
        Assert.Equal(sliceSize, slice.Size);

        slice.Size = 1;
        Assert.Equal(DataSize + 1, _buffer.Size);
        AssertReadableBytes(slice, slice.MemorySegmentOffset);
        Assert.Throws<IndexOutOfRangeException>(() => slice.Size = sliceSize + 1);
    }

    [Fact]
    public void TestReadableBytes()
    {
        Assert.Equal(_buffer.ReadableBytes, _buffer.ReadOnlySlice().ReadableBytes);
        Assert.Equal(2, _buffer.ReadOnlySlice(1, 2).ReadableBytes);
    }

    [Fact]
    public void TestGetSpan()
    {
        Assert.Equal([1], _buffer.ReadOnlySlice().GetSpan(1, 1).ToArray());
        Assert.Equal([3, 4], _buffer.ReadOnlySlice(2, 5).GetSpan(1, 2).ToArray());

        // bytes outside the slice cannot be read through it
        Assert.Throws<IndexOutOfRangeException>(() => _buffer.ReadOnlySlice(1, 2).GetSpan(1, 2).ToArray());
        Assert.Throws<IndexOutOfRangeException>(() => _buffer.ReadOnlySlice(1, 2).GetSpan(-1, 1).ToArray());
    }

    private static void AssertReadableBytes(IBuffer actualBuffer, params int[] expectedBytes)
    {
        Assert.Equal(expectedBytes, actualBuffer.GetReadableSpan().ToArray().Select(value => (int)value));
        Assert.Equal(expectedBytes.Length, actualBuffer.ReadableBytes);
    }
}
