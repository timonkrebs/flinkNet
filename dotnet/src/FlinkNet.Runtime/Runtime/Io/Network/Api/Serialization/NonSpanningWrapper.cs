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

using System.Text;
using FlinkNet.Core.Io;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Util;

namespace FlinkNet.Runtime.Io.Network.Api.Serialization;

/// <summary>Reads the records that lie completely within one buffer.</summary>
internal sealed class NonSpanningWrapper : IDataInputView
{
    /// <summary>The number of bytes in front of each record that hold its length.</summary>
    internal const int LengthBytes = sizeof(int);

    private const string BrokenSerializationErrorMessage =
        "Serializer consumed more bytes than the record had. This indicates broken serialization. If you are "
            + "using custom serialization types (IValue or IIOReadableWritable), check their serialization "
            + "methods.";

    private MemorySegment? _segment;

    private int _limit;

    private int _position;

    private MemorySegment Segment =>
        _segment ?? throw new InvalidOperationException("There is no buffer to read from.");

    private int Remaining => _limit - _position;

    internal bool HasRemaining => Remaining > 0;

    internal bool HasCompleteLength => Remaining >= LengthBytes;

    internal void Clear()
    {
        _segment = null;
        _limit = 0;
        _position = 0;
    }

    internal void InitializeFromMemorySegment(MemorySegment segment, int position, int limit)
    {
        _segment = segment;
        _position = position;
        _limit = limit;
    }

    internal IEnumerator<IBuffer> GetUnconsumedSegment() =>
        HasRemaining
            ? SingleBufferIterator(MemorySegmentFactory.Wrap(GetRemaining().ToArray()))
            : CloseableIterators.Empty<IBuffer>();

    // -------------------------------------------------------------------------------------------------------
    //                                       DataInput specific methods
    // -------------------------------------------------------------------------------------------------------

    public void ReadFully(byte[] b) => ReadFully(b, 0, b.Length);

    public void ReadFully(byte[] b, int off, int len)
    {
        Segment.Get(_position, b, off, len);
        _position += len;
    }

    public bool ReadBoolean() => ReadByte() == 1;

    public byte ReadByte() => Segment.Get(_position++);

    public int ReadUnsignedByte() => ReadByte();

    public short ReadShort()
    {
        short value = Segment.GetShortBigEndian(_position);
        _position += 2;
        return value;
    }

    public int ReadUnsignedShort() => (ushort)ReadShort();

    public char ReadChar() => (char)ReadShort();

    public int ReadInt()
    {
        int value = Segment.GetIntBigEndian(_position);
        _position += 4;
        return value;
    }

    public long ReadLong()
    {
        long value = Segment.GetLongBigEndian(_position);
        _position += 8;
        return value;
    }

    public float ReadFloat() => BitConverter.Int32BitsToSingle(ReadInt());

    public double ReadDouble() => BitConverter.Int64BitsToDouble(ReadLong());

    public string? ReadLine()
    {
        var line = new StringBuilder(32);

        int b;
        while ((b = ReadUnsignedByte()) != '\n')
        {
            if (b != '\r')
            {
                line.Append((char)b);
            }
        }

        return line.Length == 0 ? null : line.ToString();
    }

    public string ReadUTF()
    {
        int length = ReadUnsignedShort();
        string value = ModifiedUtf8.Decode(Segment.AsSpan(_position, length));
        _position += length;
        return value;
    }

    public int SkipBytes(int n)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(n);

        int toSkip = Math.Min(n, Remaining);
        _position += toSkip;
        return toSkip;
    }

    public void SkipBytesToRead(int numBytes)
    {
        int skippedBytes = SkipBytes(numBytes);

        if (skippedBytes < numBytes)
        {
            throw new EndOfStreamException("Could not skip " + numBytes + " bytes.");
        }
    }

    public int Read(byte[] b, int off, int len)
    {
        ArgumentNullException.ThrowIfNull(b);
        ArgumentOutOfRangeException.ThrowIfNegative(off);
        ArgumentOutOfRangeException.ThrowIfNegative(len);

        int toRead = Math.Min(len, Remaining);
        Segment.Get(_position, b, off, toRead);
        _position += toRead;

        return toRead;
    }

    public int Read(byte[] b) => Read(b, 0, b.Length);

    // -------------------------------------------------------------------------------------------------------

    /// <summary>The bytes that have not been read yet.</summary>
    internal ReadOnlySpan<byte> GetRemaining() => Segment.AsSpan(_position, Remaining);

    internal DeserializationResult ReadInto<T>(T target)
        where T : IIOReadableWritable
    {
        try
        {
            target.Read(this);
        }
        catch (IndexOutOfRangeException e)
        {
            throw new IOException(BrokenSerializationErrorMessage, e);
        }

        int remaining = Remaining;
        if (remaining < 0)
        {
            throw new IOException(
                BrokenSerializationErrorMessage, new IndexOutOfRangeException("Remaining = " + remaining));
        }

        return remaining == 0
            ? DeserializationResult.LastRecordFromBuffer
            : DeserializationResult.IntermediateRecordFromBuffer;
    }

    internal bool CanReadRecord(int recordLength) => recordLength <= Remaining;

    internal static IEnumerator<IBuffer> SingleBufferIterator(MemorySegment target) =>
        CloseableIterators.OfElement<IBuffer>(
            new NetworkBuffer(
                target, FreeingBufferRecycler.Instance, BufferDataType.DataBuffer, target.Size),
            buffer => buffer.RecycleBuffer());
}
