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
using FlinkNet.Core.Memory;
using Xunit;

namespace FlinkNet.Tests.Core.Memory;

/// <summary>
/// Verifies correct accesses with regards to endianness in <see cref="MemorySegment"/> (in both heap and
/// off-heap modes).
/// </summary>
public class EndiannessAccessChecks
{
    [Fact]
    public void TestOnHeapSegment()
    {
        MemorySegment segment = MemorySegmentFactory.Wrap(new byte[11111]);
        TestBigAndLittleEndianAccessUnaligned(segment);
        TestBytes(segment);
    }

    [Fact]
    public void TestOffHeapSegment()
    {
        MemorySegment segment = MemorySegmentFactory.AllocateUnpooledOffHeapMemory(11111);
        TestBigAndLittleEndianAccessUnaligned(segment);
        TestBytes(segment);
        segment.Free();
    }

    private static void TestBigAndLittleEndianAccessUnaligned(MemorySegment segment)
    {
        var random = new Random(42);
        for (int i = 0; i < 10000; i++)
        {
            long value = random.NextInt64(long.MinValue, long.MaxValue);
            int pos = random.Next(segment.Size - 7);

            // longs
            segment.PutLongLittleEndian(pos, value);
            Assert.Equal(value, BinaryPrimitives.ReverseEndianness(segment.GetLongBigEndian(pos)));
            Assert.Equal(value, segment.GetLongLittleEndian(pos));
            segment.PutLongBigEndian(pos, value);
            Assert.Equal(value, BinaryPrimitives.ReverseEndianness(segment.GetLongLittleEndian(pos)));
            Assert.Equal(value, segment.GetLongBigEndian(pos));

            // ints
            int intValue = (int)value;
            segment.PutIntLittleEndian(pos, intValue);
            Assert.Equal(intValue, BinaryPrimitives.ReverseEndianness(segment.GetIntBigEndian(pos)));
            Assert.Equal(intValue, segment.GetIntLittleEndian(pos));
            segment.PutIntBigEndian(pos, intValue);
            Assert.Equal(intValue, BinaryPrimitives.ReverseEndianness(segment.GetIntLittleEndian(pos)));
            Assert.Equal(intValue, segment.GetIntBigEndian(pos));

            // shorts
            short shortValue = (short)value;
            segment.PutShortLittleEndian(pos, shortValue);
            Assert.Equal(shortValue, BinaryPrimitives.ReverseEndianness(segment.GetShortBigEndian(pos)));
            Assert.Equal(shortValue, segment.GetShortLittleEndian(pos));
            segment.PutShortBigEndian(pos, shortValue);
            Assert.Equal(shortValue, BinaryPrimitives.ReverseEndianness(segment.GetShortLittleEndian(pos)));
            Assert.Equal(shortValue, segment.GetShortBigEndian(pos));

            // chars
            char charValue = (char)value;
            segment.PutCharLittleEndian(pos, charValue);
            Assert.Equal(charValue, BinaryPrimitives.ReverseEndianness(segment.GetCharBigEndian(pos)));
            Assert.Equal(charValue, segment.GetCharLittleEndian(pos));
            segment.PutCharBigEndian(pos, charValue);
            Assert.Equal(charValue, BinaryPrimitives.ReverseEndianness(segment.GetCharLittleEndian(pos)));
            Assert.Equal(charValue, segment.GetCharBigEndian(pos));

            // floats
            float floatValue = random.NextSingle();
            segment.PutFloatLittleEndian(pos, floatValue);
            Assert.Equal(BitConverter.SingleToInt32Bits(floatValue), segment.GetIntLittleEndian(pos));
            Assert.Equal(floatValue, segment.GetFloatLittleEndian(pos));
            segment.PutFloatBigEndian(pos, floatValue);
            Assert.Equal(BitConverter.SingleToInt32Bits(floatValue), segment.GetIntBigEndian(pos));
            Assert.Equal(floatValue, segment.GetFloatBigEndian(pos));

            // doubles
            double doubleValue = random.NextDouble();
            segment.PutDoubleLittleEndian(pos, doubleValue);
            Assert.Equal(BitConverter.DoubleToInt64Bits(doubleValue), segment.GetLongLittleEndian(pos));
            Assert.Equal(doubleValue, segment.GetDoubleLittleEndian(pos));
            segment.PutDoubleBigEndian(pos, doubleValue);
            Assert.Equal(BitConverter.DoubleToInt64Bits(doubleValue), segment.GetLongBigEndian(pos));
            Assert.Equal(doubleValue, segment.GetDoubleBigEndian(pos));
        }
    }

    /// <summary>The first byte of a big-endian value is the most significant one. The methods without a
    /// byte order in their name use that of the processor.</summary>
    private static void TestBytes(MemorySegment segment)
    {
        segment.PutLongBigEndian(1, 0x0102030405060708L);
        Assert.Equal<byte[]>([1, 2, 3, 4, 5, 6, 7, 8], segment.AsSpan(1, 8).ToArray());
        segment.PutLongLittleEndian(1, 0x0102030405060708L);
        Assert.Equal<byte[]>([8, 7, 6, 5, 4, 3, 2, 1], segment.AsSpan(1, 8).ToArray());

        bool isLittleEndian = BitConverter.IsLittleEndian;
        Assert.Equal(
            isLittleEndian ? segment.GetLongLittleEndian(1) : segment.GetLongBigEndian(1),
            segment.GetLong(1));
        Assert.Equal(
            isLittleEndian ? segment.GetIntLittleEndian(1) : segment.GetIntBigEndian(1), segment.GetInt(1));
        Assert.Equal(
            isLittleEndian ? segment.GetShortLittleEndian(1) : segment.GetShortBigEndian(1),
            segment.GetShort(1));
        Assert.Equal(
            isLittleEndian ? segment.GetCharLittleEndian(1) : segment.GetCharBigEndian(1),
            segment.GetChar(1));
    }
}
