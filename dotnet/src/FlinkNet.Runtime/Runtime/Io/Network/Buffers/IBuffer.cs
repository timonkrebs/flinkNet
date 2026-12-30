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

using System.Globalization;
using System.Text;
using FlinkNet.Core.Memory;

namespace FlinkNet.Runtime.Io.Network.Buffers;

/// <summary>
/// Wrapper for pooled <see cref="Core.Memory.MemorySegment"/> instances with reference counting.
///
/// <para>We use two different indexes for read and write operations, i.e. the <c>reader</c> and <c>writer</c>
/// index (size of written data), which specify three regions inside the memory segment:</para>
///
/// <code>
///     +-------------------+----------------+----------------+
///     | discardable bytes | readable bytes | writable bytes |
///     +-------------------+----------------+----------------+
///     |                   |                |                |
///     0      &lt;=      ReaderIndex  &lt;=      Size      &lt;=  max capacity
/// </code>
///
/// <para>The users of this class either rely on the underlying <see cref="MemorySegment"/> directly, or on
/// spans of this buffer, which do not modify either index, so the indices need to be updated manually via
/// <see cref="ReaderIndex"/> and <see cref="Size"/>.</para>
///
/// <para>PORT NOTE: in Java, a buffer is also a <c>ByteBuf</c> of Netty, which the port does not use. Spans
/// replace it, as well as Java's <c>ByteBuffer</c>.</para>
/// </summary>
public interface IBuffer
{
    /// <summary>Returns whether this buffer represents a buffer or an event.</summary>
    /// <returns>true if this is a real buffer, false if this is an event</returns>
    bool IsBuffer { get; }

    /// <summary>
    /// Returns the underlying memory segment. This method is dangerous since it ignores read only
    /// protections and omits slices. Use it only along the <see cref="MemorySegmentOffset"/>.
    ///
    /// <para>For writing use <see cref="BufferBuilder"/>.</para>
    /// </summary>
    MemorySegment MemorySegment { get; }

    /// <summary>The offset where this (potential slice) buffer's data start in the underlying memory
    /// segment.</summary>
    int MemorySegmentOffset { get; }

    /// <summary>
    /// The buffer's recycler.
    ///
    /// <para>Note that updating the recycler is an unsafe operation and this method cannot guarantee thread
    /// safety. It is important for the caller to fully understand the consequences of setting this property.
    /// Incorrectly updating the buffer recycler can result in a leak of the buffer due to using a wrong
    /// recycler to recycle buffer.</para>
    /// </summary>
    IBufferRecycler Recycler { get; set; }

    /// <summary>Releases this buffer once, i.e. reduces the reference count and recycles the buffer if the
    /// reference count reaches <c>0</c>.</summary>
    /// <seealso cref="RetainBuffer"/>
    /// <exception cref="InvalidOperationException">if the buffer has already been recycled</exception>
    void RecycleBuffer();

    /// <summary>Returns whether this buffer has been recycled or not.</summary>
    bool IsRecycled { get; }

    /// <summary>Retains this buffer for further use, increasing the reference counter by <c>1</c>.</summary>
    /// <returns><c>this</c> instance (for chained calls)</returns>
    /// <seealso cref="RecycleBuffer"/>
    /// <exception cref="InvalidOperationException">if the buffer has already been recycled</exception>
    IBuffer RetainBuffer();

    /// <summary>
    /// Returns a read-only slice of this buffer's readable bytes, i.e. between <see cref="ReaderIndex"/> and
    /// <see cref="Size"/>.
    ///
    /// <para>Reader and writer indices are not shared. Reference counters are shared but the slice is not
    /// <see cref="RetainBuffer">retained</see> automatically.</para>
    /// </summary>
    /// <returns>a read-only sliced buffer</returns>
    IBuffer ReadOnlySlice();

    /// <summary>
    /// Returns a read-only slice of this buffer.
    ///
    /// <para>Reader and writer indices are not shared. Reference counters are shared but the slice is not
    /// <see cref="RetainBuffer">retained</see> automatically.</para>
    /// </summary>
    /// <param name="index">the index to start from</param>
    /// <param name="length">the length of the slice</param>
    /// <returns>a read-only sliced buffer</returns>
    IBuffer ReadOnlySlice(int index, int length);

    /// <summary>Returns the maximum size of the buffer, i.e. the capacity of the underlying
    /// <see cref="Core.Memory.MemorySegment"/>.</summary>
    int MaxCapacity { get; }

    /// <summary>
    /// The <c>reader index</c> of this buffer.
    ///
    /// <para>This is where readable (unconsumed) bytes start in the backing memory segment.</para>
    /// </summary>
    /// <exception cref="IndexOutOfRangeException">if the index is less than <c>0</c> or greater than
    /// <see cref="Size"/></exception>
    int ReaderIndex { get; set; }

    /// <summary>
    /// The size of the written data, i.e. the <c>writer index</c>, of this buffer.
    ///
    /// <para>This is where writable bytes start in the backing memory segment.</para>
    /// </summary>
    /// <exception cref="IndexOutOfRangeException">if the index is less than <see cref="ReaderIndex"/> or
    /// greater than <see cref="MaxCapacity"/></exception>
    int Size { get; set; }

    /// <summary>Returns the number of readable bytes (same as <see cref="Size"/> -
    /// <see cref="ReaderIndex"/>).</summary>
    int ReadableBytes { get; }

    /// <summary>
    /// Gets this buffer's readable bytes, i.e. between <see cref="ReaderIndex"/> and <see cref="Size"/>. They
    /// must not be used any more after the buffer has been recycled.
    /// </summary>
    ReadOnlySpan<byte> GetReadableSpan();

    /// <summary>Gets the given bytes of this buffer. They must not be used any more after the buffer has been
    /// recycled.</summary>
    /// <exception cref="IndexOutOfRangeException">if the indexes are not without the buffer's
    /// bounds</exception>
    /// <seealso cref="GetReadableSpan"/>
    ReadOnlySpan<byte> GetSpan(int index, int length);

    /// <summary>Whether the buffer is compressed or not.</summary>
    bool IsCompressed { get; set; }

    /// <summary>The type of data this buffer represents.</summary>
    BufferDataType DataType { get; set; }

    /// <summary>The current reference counter. Increased by <see cref="RetainBuffer"/> and decreased with
    /// <see cref="RecycleBuffer"/>.</summary>
    int ReferenceCount { get; }

    string ToDebugString(bool includeHash)
    {
        var prettyString = new StringBuilder();
        prettyString.Append(CultureInfo.InvariantCulture, $"Buffer{{cnt={ReferenceCount}, size={Size}");
        if (includeHash)
        {
            // Arrays.hashCode(byte[]) of Java
            int hash = 1;
            foreach (byte value in GetReadableSpan())
            {
                hash = (31 * hash) + (sbyte)value;
            }
            prettyString.Append(CultureInfo.InvariantCulture, $", hash={hash}");
        }
        return prettyString.Append('}').ToString();
    }
}
