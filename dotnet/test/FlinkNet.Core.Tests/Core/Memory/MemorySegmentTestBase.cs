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
using Xunit;

namespace FlinkNet.Tests.Core.Memory;

/// <summary>
/// Tests for the access and transfer methods of the <see cref="MemorySegment"/>.
///
/// <para>PORT NOTE: the tests for byte buffers, for <c>DataInput</c> and <c>DataOutput</c>, and for copies
/// between a segment and unmanaged memory are left out, since <see cref="MemorySegment.AsSpan"/> replaces
/// these methods.</para>
/// </summary>
public abstract class MemorySegmentTestBase : IDisposable
{
    private readonly Random _random = new(42);

    private readonly List<MemorySegment> _segments = [];

    /// <summary>The different segment sizes.</summary>
    public static TheoryData<int> PageSizes => new() { 32 * 1024, 4 * 1024, 512 * 1024 };

    protected abstract MemorySegment Allocate(int size, object? owner);

    /// <summary>Creates a segment that is freed after the test.</summary>
    protected MemorySegment CreateSegment(int size, object? owner = null)
    {
        MemorySegment segment = Allocate(size, owner);
        _segments.Add(segment);
        return segment;
    }

    public void Dispose()
    {
        foreach (MemorySegment segment in _segments.Where(segment => !segment.IsFreed))
        {
            segment.Free();
        }
    }

    // ------------------------------------------------------------------------
    //  Access to primitives
    // ------------------------------------------------------------------------

    [Theory]
    [MemberData(nameof(PageSizes))]
    public void TestByteAccess(int pageSize) =>
        TestAccess(
            CreateSegment(pageSize), 1, (s, i, v) => s.Put(i, v), (s, i) => s.Get(i), r => (byte)r.Next());

    [Theory]
    [MemberData(nameof(PageSizes))]
    public void TestBooleanAccess(int pageSize) =>
        TestAccess(
            CreateSegment(pageSize),
            1,
            (s, i, v) => s.PutBoolean(i, v),
            (s, i) => s.GetBoolean(i),
            r => r.Next(2) == 0);

    [Fact]
    public void TestEveryOtherByteThanZeroIsTrue()
    {
        MemorySegment segment = CreateSegment(256);
        for (int i = 0; i < 256; i++)
        {
            segment.Put(i, (byte)i);
            Assert.Equal(i != 0, segment.GetBoolean(i));
        }
    }

    [Theory]
    [MemberData(nameof(PageSizes))]
    public void TestCharAccess(int pageSize) =>
        TestAccess(
            CreateSegment(pageSize),
            2,
            (s, i, v) => s.PutChar(i, v),
            (s, i) => s.GetChar(i),
            r => (char)r.Next());

    [Theory]
    [MemberData(nameof(PageSizes))]
    public void TestShortAccess(int pageSize) =>
        TestAccess(
            CreateSegment(pageSize),
            2,
            (s, i, v) => s.PutShort(i, v),
            (s, i) => s.GetShort(i),
            r => (short)r.Next());

    [Theory]
    [MemberData(nameof(PageSizes))]
    public void TestIntAccess(int pageSize) =>
        TestAccess(
            CreateSegment(pageSize),
            4,
            (s, i, v) => s.PutInt(i, v),
            (s, i) => s.GetInt(i),
            r => (int)r.NextInt64());

    [Theory]
    [MemberData(nameof(PageSizes))]
    public void TestLongAccess(int pageSize) =>
        TestAccess(
            CreateSegment(pageSize),
            8,
            (s, i, v) => s.PutLong(i, v),
            (s, i) => s.GetLong(i),
            r => r.NextInt64(long.MinValue, long.MaxValue));

    [Theory]
    [MemberData(nameof(PageSizes))]
    public void TestFloatAccess(int pageSize) =>
        TestAccess(
            CreateSegment(pageSize),
            4,
            (s, i, v) => s.PutFloat(i, v),
            (s, i) => s.GetFloat(i),
            r => r.NextSingle());

    [Theory]
    [MemberData(nameof(PageSizes))]
    public void TestDoubleAccess(int pageSize) =>
        TestAccess(
            CreateSegment(pageSize),
            8,
            (s, i, v) => s.PutDouble(i, v),
            (s, i) => s.GetDouble(i),
            r => r.NextDouble());

    private void TestAccess<T>(
        MemorySegment segment,
        int valueSize,
        Action<MemorySegment, int, T> put,
        Func<MemorySegment, int, T> get,
        Func<Random, T> next)
    {
        // test exceptions
        foreach (int index in new[]
        {
            -1, segment.Size, segment.Size - valueSize + 1,
            int.MinValue, int.MaxValue, int.MaxValue - valueSize + 1,
        })
        {
            Assert.Throws<IndexOutOfRangeException>(() => put(segment, index, default!));
            Assert.Throws<IndexOutOfRangeException>(() => get(segment, index));
        }

        // test expected correct behavior, sequential access
        TestPositions(Enumerable.Range(0, segment.Size / valueSize).Select(i => i * valueSize).ToList());

        // test expected correct behavior, random access
        var occupied = new bool[segment.Size];
        var positions = new List<int>();
        for (int i = 0; i < 1000; i++)
        {
            int position = _random.Next(segment.Size - valueSize + 1);
            Span<bool> range = occupied.AsSpan(position, valueSize);
            if (!range.Contains(true))
            {
                range.Fill(true);
                positions.Add(position);
            }
        }
        TestPositions(positions);

        void TestPositions(List<int> positions)
        {
            List<T> values = positions.ConvertAll(_ => next(_random));
            for (int i = 0; i < positions.Count; i++)
            {
                put(segment, positions[i], values[i]);
            }
            Assert.Equal(values, positions.ConvertAll(position => get(segment, position)));
        }
    }

    [Theory]
    [MemberData(nameof(PageSizes))]
    public void TestEqualTo(int pageSize)
    {
        MemorySegment seg1 = CreateSegment(pageSize);
        MemorySegment seg2 = CreateSegment(pageSize);

        byte[] referenceArray = new byte[pageSize];
        seg1.Put(0, referenceArray);
        seg2.Put(0, referenceArray);

        int i = _random.Next(pageSize - 8);

        seg1.Put(i, 10);
        Assert.False(seg1.EqualTo(seg2, i, i, 9));

        seg1.Put(i, 0);
        Assert.True(seg1.EqualTo(seg2, i, i, 9));

        seg1.Put(i + 8, 10);
        Assert.False(seg1.EqualTo(seg2, i, i, 9));
    }

    // ------------------------------------------------------------------------
    //  Bulk Byte Movements
    // ------------------------------------------------------------------------

    [Theory]
    [MemberData(nameof(PageSizes))]
    public void TestBulkBytePutExceptions(int pageSize)
    {
        MemorySegment segment = CreateSegment(pageSize);
        TestBulkByteExceptions(pageSize, segment.Put, segment.Put);
    }

    /// <summary>PORT NOTE: Java's test calls <c>put</c> as well.</summary>
    [Theory]
    [MemberData(nameof(PageSizes))]
    public void TestBulkByteGetExceptions(int pageSize)
    {
        MemorySegment segment = CreateSegment(pageSize);
        TestBulkByteExceptions(pageSize, segment.Get, segment.Get);
    }

    private static void TestBulkByteExceptions(
        int pageSize, Action<int, byte[]> copyArray, Action<int, byte[], int, int> copyRange)
    {
        byte[] bytes = new byte[pageSize / 4];

        // wrong positions into memory segment
        foreach (int index in new[]
        {
            -1, int.MinValue, pageSize, pageSize - bytes.Length + 1,
            int.MaxValue, int.MaxValue - bytes.Length + 1, (3 * (pageSize / 4)) + 1,
        })
        {
            Assert.Throws<IndexOutOfRangeException>(() => copyArray(index, bytes));
        }
        foreach ((int index, int offset, int length) in new[]
        {
            (-1, 4, 5),
            (int.MinValue, 4, 5),
            (pageSize, 6, 44),
            (pageSize - 5, 3, 6),
            (int.MaxValue, 10, 20),
            (int.MaxValue - 11, 11, 11),
            ((3 * (pageSize / 4)) + 2, 0, bytes.Length - 1),
            ((7 * (pageSize / 8)) + 1, 0, bytes.Length / 2),

            // wrong array positions / lengths
            (0, -1, 1),
            (0, -1, bytes.Length + 1),
            (0, 0, -1),
            (0, int.MinValue, bytes.Length),
            (0, int.MaxValue, bytes.Length),
            (0, int.MaxValue - bytes.Length + 1, bytes.Length),

            // case where negative offset and negative index compensate each other
            (-2, -1, bytes.Length / 2),
        })
        {
            Assert.Throws<IndexOutOfRangeException>(() => copyRange(index, bytes, offset, length));
        }
    }

    [Theory]
    [MemberData(nameof(PageSizes))]
    public void TestBulkByteAccess(int pageSize)
    {
        // test expected correct behavior with default offset / length
        {
            MemorySegment segment = CreateSegment(pageSize);
            byte[][] expected = Enumerable.Range(0, 8).Select(_ => RandomBytes(pageSize / 8)).ToArray();
            for (int i = 0; i < 8; i++)
            {
                segment.Put(i * (pageSize / 8), expected[i]);
            }

            byte[] actual = new byte[pageSize / 8];
            for (int i = 0; i < 8; i++)
            {
                segment.Get(i * (pageSize / 8), actual);
                Assert.Equal(expected[i], actual);
            }
        }

        // test expected correct behavior with specific offset / length
        {
            MemorySegment segment = CreateSegment(pageSize);
            byte[] expected = RandomBytes(pageSize);
            for (int i = 0; i < 16; i++)
            {
                segment.Put(i * (pageSize / 16), expected, i * (pageSize / 16), pageSize / 16);
            }

            byte[] actual = new byte[pageSize];
            for (int i = 0; i < 16; i++)
            {
                segment.Get(i * (pageSize / 16), actual, i * (pageSize / 16), pageSize / 16);
            }
            Assert.Equal(expected, actual);
        }

        // put segments of various lengths to various positions
        {
            MemorySegment segment = CreateSegment(pageSize);
            byte[] expected = new byte[pageSize];
            segment.Put(0, expected, 0, pageSize);

            for (int i = 0; i < 200; i++)
            {
                int numBytes = _random.Next(pageSize - 10) + 1;
                int position = _random.Next(pageSize - numBytes + 1);
                byte[] data = RandomBytes((_random.Next(3) + 1) * numBytes);
                int dataStartPosition = _random.Next(data.Length - numBytes + 1);

                Array.Copy(data, dataStartPosition, expected, position, numBytes);
                segment.Put(position, data, dataStartPosition, numBytes);
            }

            byte[] validation = new byte[pageSize];
            segment.Get(0, validation);
            Assert.Equal(expected, validation);
        }

        // get segments with various contents
        {
            MemorySegment segment = CreateSegment(pageSize);
            byte[] contents = RandomBytes(pageSize);
            segment.Put(0, contents);

            for (int i = 0; i < 200; i++)
            {
                int numBytes = _random.Next(pageSize / 8) + 1;
                int position = _random.Next(pageSize - numBytes + 1);
                byte[] expected = RandomBytes((_random.Next(3) + 1) * numBytes);
                int dataStartPosition = _random.Next(expected.Length - numBytes + 1);

                byte[] data = (byte[])expected.Clone();
                segment.Get(position, data, dataStartPosition, numBytes);

                // the bytes before and after the range stay the same
                Array.Copy(contents, position, expected, dataStartPosition, numBytes);
                Assert.Equal(expected, data);
            }
        }
    }

    // ------------------------------------------------------------------------
    //  Comparing and swapping
    // ------------------------------------------------------------------------

    [Theory]
    [MemberData(nameof(PageSizes))]
    public void TestCompareBytes(int pageSize) =>
        AssertCompareBytes(CreateSegment(pageSize), CreateSegment(pageSize), _random);

    internal static void AssertCompareBytes(MemorySegment seg1, MemorySegment seg2, Random random)
    {
        const int shift = 16666;
        int pageSize = seg1.Size;
        byte[] bytes1 = new byte[pageSize];
        byte[] bytes2 = new byte[pageSize];

        int stride = pageSize / 255;
        for (int i = 0; i < pageSize; i++)
        {
            byte value = (byte)(i / stride);
            bytes1[i] = value;
            if (i + shift < bytes2.Length)
            {
                bytes2[i + shift] = value;
            }
        }

        seg1.Put(0, bytes1);
        seg2.Put(0, bytes2);

        for (int i = 0; i < 1000; i++)
        {
            int pos1 = random.Next(bytes1.Length);
            int pos2 = random.Next(bytes2.Length);
            int len = Math.Min(
                Math.Min(bytes1.Length - pos1, bytes2.Length - pos2), random.Next(pageSize / 50));

            Assert.Equal(
                Math.Sign(bytes1.AsSpan(pos1, len).SequenceCompareTo(bytes2.AsSpan(pos2, len))),
                seg1.Compare(seg2, pos1, pos2, len));
        }
    }

    [Fact]
    public void TestCompareBytesWithDifferentLength()
    {
        MemorySegment seg1 = CreateSegment(4);
        MemorySegment seg2 = CreateSegment(4);
        seg1.Put(0, "abc"u8.ToArray());
        seg2.Put(0, "abcd"u8.ToArray());

        Assert.Equal(-1, seg1.Compare(seg2, 0, 0, 3, 4));
        Assert.Equal(0, seg1.Compare(seg2, 0, 0, 3, 3));
        Assert.Equal(1, seg1.Compare(seg2, 0, 0, 3, 2));
        Assert.Equal(-3, seg1.Compare(seg2, 0, 0, 1, 4));
        Assert.Equal(2, seg1.Compare(seg2, 0, 0, 3, 1));

        // test non-zero offset
        Assert.Equal(-1, seg1.Compare(seg2, 1, 1, 2, 3));
        Assert.Equal(0, seg1.Compare(seg2, 1, 1, 2, 2));
        Assert.Equal(1, seg1.Compare(seg2, 1, 1, 2, 1));

        // the content counts more than the length
        Assert.Equal(1, seg1.Compare(seg2, 1, 0, 1, 4));
        Assert.Equal(-1, seg1.Compare(seg2, 0, 1, 3, 1));
    }

    [Theory]
    [MemberData(nameof(PageSizes))]
    public void TestSwapBytes(int pageSize) =>
        AssertSwapBytes(CreateSegment(pageSize), CreateSegment(pageSize / 2), _random);

    internal static void AssertSwapBytes(MemorySegment seg1, MemorySegment seg2, Random random)
    {
        int halfPageSize = seg2.Size;
        seg1.Put(0, new byte[seg1.Size]);
        seg2.Put(0, Enumerable.Repeat((byte)1, halfPageSize).ToArray());

        // swap the second half of the first segment with the second segment
        int pos = 0;
        while (pos < halfPageSize)
        {
            int len = Math.Min(random.Next(seg1.Size / 40), halfPageSize - pos);
            seg1.SwapBytes(new byte[len], seg2, pos + halfPageSize, pos, len);
            pos += len;
        }

        // the second segment should now be all zeros, the first segment should have one in its second half
        Assert.False(seg1.AsSpan(0, halfPageSize).ContainsAnyExcept((byte)0));
        Assert.False(seg2.AsSpan(0, halfPageSize).ContainsAnyExcept((byte)0));
        Assert.False(seg1.AsSpan(halfPageSize, halfPageSize).ContainsAnyExcept((byte)1));
    }

    [Fact]
    public void TestCheckAgainstOverflowUnderflowOnRelease()
    {
        MemorySegment segment = CreateSegment(512);
        segment.Free();

        foreach (int index in new[] { 0, int.MaxValue, int.MinValue })
        {
            Assert.Throws<InvalidOperationException>(() => segment.Get(index));
            Assert.Throws<InvalidOperationException>(() => segment.GetLong(index));
        }
    }

    // ------------------------------------------------------------------------
    //  Miscellaneous
    // ------------------------------------------------------------------------

    /// <summary>PORT NOTE: this is Java's test for wrapping a part of a segment in a byte buffer. In
    /// contrast to a byte buffer, a span must not be used after the segment has been freed.</summary>
    [Fact]
    public void TestAsSpan()
    {
        MemorySegment segment = CreateSegment(1024);

        Assert.Equal(47, segment.AsSpan(13, 47).Length);
        Assert.Equal(267, segment.AsSpan(500, 267).Length);
        Assert.Equal(1024, segment.AsSpan(0, 1024).Length);
        Assert.Equal(0, segment.AsSpan(1024, 0).Length);

        // verify that operations on the span are correctly reflected in the memory segment
        segment.AsSpan(13, 47).Fill(0xAB);
        Assert.Equal(0, segment.Get(12));
        Assert.Equal(0xAB, segment.Get(13));
        Assert.Equal(0xAB, segment.Get(59));
        Assert.Equal(0, segment.Get(60));

        Assert.Throws<IndexOutOfRangeException>(() => segment.AsSpan(-1, 20));
        Assert.Throws<IndexOutOfRangeException>(() => segment.AsSpan(10, -20));
        Assert.Throws<IndexOutOfRangeException>(() => segment.AsSpan(10, 1024));
        Assert.Throws<IndexOutOfRangeException>(() => segment.AsSpan(int.MaxValue, int.MaxValue));

        segment.Free();
        Assert.Throws<InvalidOperationException>(() => segment.AsSpan(13, 47));
    }

    [Fact]
    public void TestOwner()
    {
        // a segment without an owner has a null owner
        Assert.Null(CreateSegment(64).GetOwner());

        object theOwner = new();
        MemorySegment segment = CreateSegment(64, theOwner);
        Assert.Same(theOwner, segment.GetOwner());

        segment.Free();
        Assert.Same(theOwner, segment.GetOwner());
    }

    [Fact]
    public void TestSizeAndFreeing()
    {
        const int segmentSize = 651;
        MemorySegment segment = CreateSegment(segmentSize);

        Assert.Equal(segmentSize, segment.Size);
        Assert.False(segment.IsFreed);

        segment.Free();
        Assert.True(segment.IsFreed);
        Assert.Equal(segmentSize, segment.Size);

        Assert.Throws<InvalidOperationException>(segment.Free);
    }

    private byte[] RandomBytes(int length)
    {
        byte[] bytes = new byte[length];
        _random.NextBytes(bytes);
        return bytes;
    }
}
