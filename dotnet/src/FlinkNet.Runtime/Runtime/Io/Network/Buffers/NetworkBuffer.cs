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

namespace FlinkNet.Runtime.Io.Network.Buffers;

/// <summary>Wrapper for pooled <see cref="Core.Memory.MemorySegment"/> instances.</summary>
public sealed class NetworkBuffer : IBuffer
{
    private readonly MemorySegment _memorySegment;

    private int _referenceCount = 1;
    private int _readerIndex;
    private int _writerIndex;

    /// <summary>
    /// Creates a new buffer instance backed by the given <paramref name="memorySegment"/> with <c>0</c> for
    /// the <see cref="ReaderIndex"/> and <paramref name="size"/> as <see cref="Size"/>.
    /// </summary>
    /// <param name="memorySegment">backing memory segment (defines <see cref="MaxCapacity"/>)</param>
    /// <param name="recycler">will be called to recycle this buffer once the reference count is
    /// <c>0</c></param>
    /// <param name="dataType">the <see cref="BufferDataType"/> this buffer represents</param>
    /// <param name="size">current size of data in the buffer, i.e. the writer index to set</param>
    /// <param name="isCompressed">whether the buffer is compressed or not</param>
    public NetworkBuffer(
        MemorySegment memorySegment,
        IBufferRecycler recycler,
        BufferDataType dataType = BufferDataType.DataBuffer,
        int size = 0,
        bool isCompressed = false)
    {
        ArgumentNullException.ThrowIfNull(memorySegment);
        ArgumentNullException.ThrowIfNull(recycler);

        _memorySegment = memorySegment;
        Recycler = recycler;
        DataType = dataType;
        IsCompressed = isCompressed;
        Size = size;
    }

    public bool IsBuffer => DataType.IsBuffer();

    public MemorySegment MemorySegment
    {
        get
        {
            EnsureAccessible();
            return _memorySegment;
        }
    }

    public int MemorySegmentOffset => 0;

    public IBufferRecycler Recycler { get; set; }

    public bool IsRecycled => ReferenceCount == 0;

    public int ReferenceCount => Volatile.Read(ref _referenceCount);

    public int MaxCapacity => _memorySegment.Size;

    public int ReaderIndex
    {
        get => _readerIndex;
        set
        {
            BufferBounds.CheckIndexes(value, _writerIndex, MaxCapacity);
            _readerIndex = value;
        }
    }

    public int Size
    {
        get => _writerIndex;
        set
        {
            BufferBounds.CheckIndexes(_readerIndex, value, MaxCapacity);
            _writerIndex = value;
        }
    }

    public int ReadableBytes => _writerIndex - _readerIndex;

    public bool IsCompressed { get; set; }

    public BufferDataType DataType { get; set; }

    public void RecycleBuffer()
    {
        if (ChangeReferenceCount(-1) == 0)
        {
            Recycler.Recycle(_memorySegment);
        }
    }

    public IBuffer RetainBuffer()
    {
        ChangeReferenceCount(1);
        return this;
    }

    /// <inheritdoc cref="IBuffer.ReadOnlySlice()"/>
    public ReadOnlySlicedNetworkBuffer ReadOnlySlice() => ReadOnlySlice(_readerIndex, ReadableBytes);

    /// <inheritdoc cref="IBuffer.ReadOnlySlice(int, int)"/>
    public ReadOnlySlicedNetworkBuffer ReadOnlySlice(int index, int length)
    {
        // PORT NOTE: Java's condition is the wrong way round, so it rejects a slice of the whole data, but
        // not of a part.
        if (IsCompressed && index + length != _writerIndex)
        {
            throw new InvalidOperationException("Unable to partially slice a compressed buffer.");
        }
        BufferBounds.CheckSlice(index, length, MaxCapacity);
        return new ReadOnlySlicedNetworkBuffer(this, index, length, IsCompressed);
    }

    public ReadOnlySpan<byte> GetReadableSpan() => GetSpan(_readerIndex, ReadableBytes);

    public ReadOnlySpan<byte> GetSpan(int index, int length)
    {
        EnsureAccessible();
        return _memorySegment.AsSpan(index, length);
    }

    IBuffer IBuffer.ReadOnlySlice() => ReadOnlySlice();

    IBuffer IBuffer.ReadOnlySlice(int index, int length) => ReadOnlySlice(index, length);

    private int ChangeReferenceCount(int change)
    {
        int count = ReferenceCount;
        while (true)
        {
            if (count == 0)
            {
                throw CreateRecycledException();
            }

            int newCount = checked(count + change);
            int previous = Interlocked.CompareExchange(ref _referenceCount, newCount, count);
            if (previous == count)
            {
                return newCount;
            }
            count = previous;
        }
    }

    private void EnsureAccessible()
    {
        if (ReferenceCount == 0)
        {
            throw CreateRecycledException();
        }
    }

    private static InvalidOperationException CreateRecycledException() =>
        new("The buffer has already been recycled.");
}
