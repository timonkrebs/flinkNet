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

/// <summary>
/// Read-only sliced <see cref="IBuffer"/> implementation wrapping a <see cref="NetworkBuffer"/>'s sub-region.
///
/// <para><b>BEWARE:</b> We do not guarantee to block every operation that is able to write data but all
/// returned data structures should be handled as if it was!.</para>
/// </summary>
public sealed class ReadOnlySlicedNetworkBuffer : IBuffer
{
    private readonly NetworkBuffer _buffer;

    private int _readerIndex;
    private int _writerIndex;

    /// <summary>
    /// Creates a buffer which shares the memory segment of the given buffer and exposed the given sub-region
    /// only.
    ///
    /// <para>Reader and writer indices are not shared. Reference counters are shared but the slice is not
    /// <see cref="RetainBuffer">retained</see> automatically.</para>
    /// </summary>
    /// <param name="buffer">the buffer to derive from</param>
    /// <param name="memorySegmentOffset">the index in the buffer to start from</param>
    /// <param name="length">the length of the slice</param>
    /// <param name="isCompressed">whether the buffer is compressed or not</param>
    internal ReadOnlySlicedNetworkBuffer(
        NetworkBuffer buffer, int memorySegmentOffset, int length, bool isCompressed)
    {
        _buffer = buffer;
        _writerIndex = length;
        MemorySegmentOffset = memorySegmentOffset;
        MaxCapacity = length;
        DataType = buffer.DataType;
        IsCompressed = isCompressed;
    }

    public bool IsBuffer => DataType.IsBuffer();

    /// <summary>
    /// Returns the underlying memory segment.
    ///
    /// <para><b>BEWARE:</b> Although we cannot set the memory segment read-only it should be handled as if it
    /// was!.</para>
    /// </summary>
    public MemorySegment MemorySegment => _buffer.MemorySegment;

    public int MemorySegmentOffset { get; }

    public IBufferRecycler Recycler
    {
        get => _buffer.Recycler;
        set => _buffer.Recycler = value;
    }

    public bool IsRecycled => _buffer.IsRecycled;

    public int ReferenceCount => _buffer.ReferenceCount;

    public int MaxCapacity { get; }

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

    public void RecycleBuffer() => _buffer.RecycleBuffer();

    public IBuffer RetainBuffer()
    {
        _buffer.RetainBuffer();
        return this;
    }

    /// <inheritdoc cref="IBuffer.ReadOnlySlice()"/>
    public ReadOnlySlicedNetworkBuffer ReadOnlySlice() => ReadOnlySlice(_readerIndex, ReadableBytes);

    /// <inheritdoc cref="IBuffer.ReadOnlySlice(int, int)"/>
    public ReadOnlySlicedNetworkBuffer ReadOnlySlice(int index, int length)
    {
        if (IsCompressed && index + length != _writerIndex)
        {
            throw new InvalidOperationException("Unable to partially slice a compressed buffer.");
        }
        BufferBounds.CheckSlice(index, length, MaxCapacity);
        return new ReadOnlySlicedNetworkBuffer(_buffer, MemorySegmentOffset + index, length, IsCompressed);
    }

    public ReadOnlySpan<byte> GetReadableSpan() => GetSpan(_readerIndex, ReadableBytes);

    public ReadOnlySpan<byte> GetSpan(int index, int length)
    {
        BufferBounds.CheckSlice(index, length, MaxCapacity);
        return _buffer.GetSpan(MemorySegmentOffset + index, length);
    }

    IBuffer IBuffer.ReadOnlySlice() => ReadOnlySlice();

    IBuffer IBuffer.ReadOnlySlice(int index, int length) => ReadOnlySlice(index, length);
}
