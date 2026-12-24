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

using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base.Arrays;
using FlinkNet.Core.Memory;
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.SerializerTestUtils;

namespace FlinkNet.Tests.Api.Common.TypeUtils.Base.Arrays;

/// <summary>
/// Tests for the <see cref="PrimitiveArraySerializer{T}"/>.
///
/// <para>PORT NOTE: Java has a serializer and a test class for each primitive type. The classes below
/// have the data of these tests.</para>
/// </summary>
/// <param name="writeElement">Writes an element in the same way as Java's serializer.</param>
/// <param name="expectedData">The array that <see cref="GetExample"/> returns, as written by Java.</param>
public abstract class PrimitiveArraySerializerTestBase<T>(
    Action<IDataOutputView, T> writeElement, string expectedData) : SerializerTestBase<T[]>
    where T : struct
{
    protected override TypeSerializer<T[]> CreateSerializer() => PrimitiveArraySerializer<T>.Instance;

    protected override int ExpectedLength => -1;

    protected override bool DeepEquals(T[] expected, T[] actual) => expected.SequenceEqual(actual);

    protected abstract T[] GetExample();

    [Fact]
    public void TestFormat() =>
        Assert.Equal(expectedData, Convert.ToHexString(Write(CreateSerializer(), GetExample())));

    /// <summary>The serializer converts blocks of elements, but the format is that of single
    /// elements.</summary>
    [Fact]
    public void TestFormatOfSingleElements()
    {
        var random = new Random(4711);
        TypeSerializer<T[]> serializer = CreateSerializer();
        int block = 4096 / Unsafe.SizeOf<T>();
        foreach (int length in new[] { 0, 1, 7, block - 1, block, block + 1, 3 * block + 5 })
        {
            T[] array = CreateRandomArray(length, random);
            var output = new DataOutputSerializer(64);
            output.WriteInt(length);
            foreach (T element in array)
            {
                writeElement(output, element);
            }
            byte[] expected = output.GetCopyOfBuffer();

            Assert.Equal(expected, Write(serializer, array));
            Assert.Equal(expected, Copy(serializer, expected));
            T[] result = Read(serializer, expected);
            Assert.Equal(length, result.Length);
            Assert.Equal(expected, Write(serializer, result));

            Assert.Throws<EndOfStreamException>(
                () => serializer.Deserialize(new DataInputDeserializer(expected, 0, expected.Length - 1)));
        }
    }

    private static T[] CreateRandomArray(int length, Random random)
    {
        var array = new T[length];
        random.NextBytes(MemoryMarshal.AsBytes(array.AsSpan()));
        if (array is bool[] values)
        {
            for (int i = 0; i < length; i++)
            {
                values[i] = random.Next(2) == 1;
            }
        }
        return array;
    }

    [Fact]
    public void TestMutability()
    {
        TypeSerializer<T[]> serializer = CreateSerializer();
        Assert.False(serializer.IsImmutableType);

        T[] array = GetExample();
        T[] copy = serializer.Copy(array);
        T[] copyWithReuse = serializer.Copy(array, new T[array.Length]);
        T first = array[0];
        array[0] = array[1];
        Assert.NotEqual(first, array[0]);
        Assert.Equal(first, copy[0]);
        Assert.Equal(first, copyWithReuse[0]);
    }

    [Fact]
    public void TestNull()
    {
        Assert.Throws<ArgumentNullException>(() => Write(CreateSerializer(), null!));
        Assert.Throws<ArgumentNullException>(() => CreateSerializer().Copy(null!));
    }
}

/// <inheritdoc/>
public class BooleanPrimitiveArraySerializerTest() : PrimitiveArraySerializerTestBase<bool>(
    (output, element) => output.WriteBoolean(element), "00000003010001")
{
    protected override bool[] GetExample() => [true, false, true];

    protected override bool[][] GetTestData() =>
    [
        [true, false, true, true, true, true, false, true],
        [],
        [false, true, false, false, false, false, true, false],
    ];

    /// <summary>As in Java, each byte but 0 stands for true.</summary>
    [Fact]
    public void TestOtherBytes()
    {
        bool[] array = Read(CreateSerializer(), [0, 0, 0, 4, 2, 0, 255, 1]);

        Assert.Equal(new[] { true, false, true, true }, array);
        Assert.Equal(new byte[] { 1, 0, 1, 1 }, MemoryMarshal.AsBytes(array.AsSpan()).ToArray());
    }
}

/// <inheritdoc/>
public class BytePrimitiveArraySerializerTest() : PrimitiveArraySerializerTestBase<byte>(
    (output, element) => output.WriteByte(element), "0000000401FF807F")
{
    protected override byte[] GetExample() => [1, 255, 128, 127];

    protected override byte[][] GetTestData()
    {
        var random = new Random(346283764);
        return
        [
            CreateRandomByteArray(random), CreateRandomByteArray(random), [],
            CreateRandomByteArray(random), CreateRandomByteArray(random), CreateRandomByteArray(random), [],
            CreateRandomByteArray(random), CreateRandomByteArray(random), CreateRandomByteArray(random), [],
        ];
    }

    private static byte[] CreateRandomByteArray(Random random)
    {
        byte[] data = new byte[random.Next(1024 * 1024)];
        random.NextBytes(data);
        return data;
    }
}

/// <inheritdoc/>
public class SBytePrimitiveArraySerializerTest() : PrimitiveArraySerializerTestBase<sbyte>(
    (output, element) => output.WriteByte(element), "0000000401FF807F")
{
    protected override sbyte[] GetExample() => [1, -1, -128, 127];

    protected override sbyte[][] GetTestData() =>
        [[0, 1, 2, 3, -1, -2, -3, sbyte.MaxValue, sbyte.MinValue], []];
}

/// <inheritdoc/>
public class ShortPrimitiveArraySerializerTest() : PrimitiveArraySerializerTestBase<short>(
    (output, element) => output.WriteShort(element), "000000030001FFFE0102")
{
    protected override short[] GetExample() => [1, -2, 258];

    protected override short[][] GetTestData() =>
    [
        [0, 1, 2, 3, -1, -2, -3, short.MaxValue, short.MinValue],
        [],
        [-1, -2, 9673, 26782, 0, 0, 0],
    ];
}

/// <inheritdoc/>
public class IntPrimitiveArraySerializerTest() : PrimitiveArraySerializerTestBase<int>(
    (output, element) => output.WriteInt(element), "0000000300000001FFFFFFFE01020304")
{
    protected override int[] GetExample() => [1, -2, 16909060];

    protected override int[][] GetTestData() =>
    [
        [0, 1, 2, 3, -1, -2, -3, int.MaxValue, int.MinValue],
        [],
        [-1, -2, 96769243, 26782, 0, 0, 0],
    ];

    /// <summary>A view can serialize other arrays while it writes one.</summary>
    [Fact]
    public void TestNestedUse()
    {
        TypeSerializer<int[]> serializer = CreateSerializer();
        var stream = new StreamWithNestedUse(() => Write(serializer, new int[2000]));

        serializer.Serialize([1, 2, 3], new DataOutputViewStreamWrapper(stream));

        Assert.Equal("00000003000000010000000200000003", Convert.ToHexString(stream.ToArray()));
    }

    private sealed class StreamWithNestedUse(Action beforeWrite) : MemoryStream
    {
        public override void Write(byte[] buffer, int offset, int count)
        {
            beforeWrite();
            base.Write(buffer, offset, count);
        }

        public override void Write(ReadOnlySpan<byte> buffer)
        {
            beforeWrite();
            base.Write(buffer);
        }
    }
}

/// <inheritdoc/>
public class LongPrimitiveArraySerializerTest() : PrimitiveArraySerializerTestBase<long>(
    (output, element) => output.WriteLong(element),
    "000000030000000000000001FFFFFFFFFFFFFFFE0102030405060708")
{
    protected override long[] GetExample() => [1, -2, 72623859790382856];

    protected override long[][] GetTestData() =>
    [
        [0, 1, 2, 3, -1, -2, -3, long.MaxValue, long.MinValue],
        [],
        [-1, -2, 96769243, 26782, 0, 0, 0],
    ];
}

/// <inheritdoc/>
public class FloatPrimitiveArraySerializerTest() : PrimitiveArraySerializerTestBase<float>(
    (output, element) => output.WriteFloat(element), "000000033FC00000800000007FC00000")
{
    // all NaN values are written as the same bits
    protected override float[] GetExample() => [1.5f, -0f, BitConverter.UInt32BitsToSingle(0xffc00001)];

    protected override float[][] GetTestData() =>
    [
        [0, 1, 2, 3, -1, -2, -3, int.MaxValue, int.MinValue, float.MaxValue, float.Epsilon],
        [float.NegativeInfinity],
        [],
        [-1, -2, 96769243, float.NaN, float.PositiveInfinity, 26782, MinNormal, 0, 0, 0],
    ];

    private const float MinNormal = 1.17549435E-38f;
}

/// <inheritdoc/>
public class DoublePrimitiveArraySerializerTest() : PrimitiveArraySerializerTestBase<double>(
    (output, element) => output.WriteDouble(element),
    "000000033FF800000000000080000000000000007FF8000000000000")
{
    // all NaN values are written as the same bits
    protected override double[] GetExample() =>
        [1.5, -0.0, BitConverter.UInt64BitsToDouble(0xfff8000000000001)];

    protected override double[][] GetTestData() =>
    [
        [0, 1, 2, 3, -1, -2, -3, int.MaxValue, int.MinValue, double.MaxValue, double.Epsilon],
        [double.NegativeInfinity],
        [],
        [-1, -2, 96769243, double.NaN, double.PositiveInfinity, 26782, MinNormal, 0, 0, 0],
    ];

    private const double MinNormal = 2.2250738585072014E-308;
}

/// <inheritdoc/>
public class CharPrimitiveArraySerializerTest() : PrimitiveArraySerializerTestBase<char>(
    (output, element) => output.WriteChar(element), "00000002006120AC")
{
    protected override char[] GetExample() => ['a', '€'];

    protected override char[][] GetTestData() =>
    [
        [(char)0, (char)1, (char)2, (char)3, char.MaxValue, char.MinValue],
        [],
        ['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm'],
    ];
}
