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

using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using FlinkNet.Annotations;
using FlinkNet.Core.Memory;
using FlinkNet.Util;

namespace FlinkNet.Api.Common.TypeUtils.Base.Arrays;

/// <summary>
/// A serializer for arrays of a primitive type, such as <c>int[]</c>.
///
/// <para>PORT NOTE: Java has a class for each primitive type, which writes one element after the other.
/// In .NET, this is several times slower than in Java, so this class converts the elements in
/// blocks.</para>
/// </summary>
/// <typeparam name="T">The type of the elements, a type with a constant in
/// <see cref="TypeInfo.PrimitiveArrayTypeInfo"/>.</typeparam>
[Internal]
public sealed class PrimitiveArraySerializer<T> : TypeSerializerSingleton<T[]>
    where T : struct
{
    private static readonly int ElementSize = Unsafe.SizeOf<T>();

    private static readonly T[] Empty = [];

    public static readonly PrimitiveArraySerializer<T> Instance = new();

    private PrimitiveArraySerializer()
    {
    }

    public override bool IsImmutableType => false;

    public override T[] CreateInstance() => Empty;

    public override T[] Copy(T[] from)
    {
        ArgumentNullException.ThrowIfNull(from);
        return from.AsSpan().ToArray();
    }

    public override T[] Copy(T[] from, T[] reuse) => Copy(from);

    public override int Length => -1;

    public override void Serialize(T[] record, IDataOutputView target)
    {
        ArgumentNullException.ThrowIfNull(record);

        target.WriteInt(record.Length);
        // for the runtime, an sbyte[] is a byte[], too
        if (record is byte[] bytes)
        {
            target.Write(bytes);
            return;
        }

        byte[] block = PrimitiveArrayBlock.Take();
        ReadOnlySpan<T> elements = record;
        while (!elements.IsEmpty)
        {
            int count = Math.Min(elements.Length, block.Length / ElementSize);
            int size = count * ElementSize;
            Write(elements[..count], block.AsSpan(0, size));
            target.Write(block, 0, size);
            elements = elements[count..];
        }
        PrimitiveArrayBlock.Return(block);
    }

    public override T[] Deserialize(IDataInputView source)
    {
        var result = new T[source.ReadInt()];
        if (result is byte[] bytes)
        {
            source.ReadFully(bytes);
            return result;
        }

        byte[] block = PrimitiveArrayBlock.Take();
        Span<T> elements = result;
        while (!elements.IsEmpty)
        {
            int count = Math.Min(elements.Length, block.Length / ElementSize);
            int size = count * ElementSize;
            source.ReadFully(block, 0, size);
            Read(block.AsSpan(0, size), elements[..count]);
            elements = elements[count..];
        }
        PrimitiveArrayBlock.Return(block);
        return result;
    }

    public override T[] Deserialize(T[] reuse, IDataInputView source) => Deserialize(source);

    public override void Copy(IDataInputView source, IDataOutputView target)
    {
        int length = source.ReadInt();
        target.WriteInt(length);
        target.Write(source, checked(length * ElementSize));
    }

    // --------------------------------------------------------------------------------------------
    //  Blocks, whose elements have the same form as if they were written one by one
    // --------------------------------------------------------------------------------------------

    private static void Write(ReadOnlySpan<T> elements, Span<byte> block)
    {
        elements.CopyTo(MemoryMarshal.Cast<byte, T>(block));
        // all NaN values are written as the same bits
        if (typeof(T) == typeof(float))
        {
            foreach (ref float value in MemoryMarshal.Cast<byte, float>(block))
            {
                value = BitConverter.Int32BitsToSingle(JavaPrimitives.FloatToIntBits(value));
            }
        }
        else if (typeof(T) == typeof(double))
        {
            foreach (ref double value in MemoryMarshal.Cast<byte, double>(block))
            {
                value = BitConverter.Int64BitsToDouble(JavaPrimitives.DoubleToLongBits(value));
            }
        }
        ConvertByteOrder(block);
    }

    private static void Read(Span<byte> block, Span<T> elements)
    {
        ConvertByteOrder(block);
        if (typeof(T) == typeof(bool))
        {
            // each byte except for 0 means true, but a bool has to be 0 or 1
            foreach (ref byte value in block)
            {
                value = value == 0 ? (byte)0 : (byte)1;
            }
        }
        MemoryMarshal.Cast<byte, T>(block).CopyTo(elements);
    }

    /// <summary>Converts the elements between the byte order of this machine and that of the serialized
    /// data, which is big-endian.</summary>
    private static void ConvertByteOrder(Span<byte> block)
    {
        if (!BitConverter.IsLittleEndian)
        {
            return;
        }
        if (ElementSize == sizeof(short))
        {
            Span<short> values = MemoryMarshal.Cast<byte, short>(block);
            BinaryPrimitives.ReverseEndianness(values, values);
        }
        else if (ElementSize == sizeof(int))
        {
            Span<int> values = MemoryMarshal.Cast<byte, int>(block);
            BinaryPrimitives.ReverseEndianness(values, values);
        }
        else if (ElementSize == sizeof(long))
        {
            Span<long> values = MemoryMarshal.Cast<byte, long>(block);
            BinaryPrimitives.ReverseEndianness(values, values);
        }
    }

    // --------------------------------------------------------------------------------------------

    public override TypeSerializerSnapshot<T[]> SnapshotConfiguration() =>
        new PrimitiveArraySerializerSnapshot();

    /// <summary>Serializer configuration snapshot for compatibility and format evolution.</summary>
    public sealed class PrimitiveArraySerializerSnapshot : SimpleTypeSerializerSnapshot<T[]>
    {
        public PrimitiveArraySerializerSnapshot()
            : base(() => Instance)
        {
        }
    }
}

/// <summary>The memory in which a thread converts the elements of arrays. While it is in use, no other
/// array can use it, even if a view itself serializes arrays.</summary>
internal static class PrimitiveArrayBlock
{
    private const int Size = 4096;

    [ThreadStatic]
    private static byte[]? t_block;

    public static byte[] Take()
    {
        byte[] block = t_block ?? new byte[Size];
        t_block = null;
        return block;
    }

    public static void Return(byte[] block) => t_block = block;
}
