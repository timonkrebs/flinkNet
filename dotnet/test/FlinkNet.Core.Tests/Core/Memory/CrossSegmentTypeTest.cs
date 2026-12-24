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

/// <summary>Verifies interoperability between heap and off-heap modes of
/// <see cref="MemorySegment"/>.</summary>
public class CrossSegmentTypeTest
{
    private const int PageSize = 32 * 1024;

    /// <summary>Whether the first and the second segment are off-heap.</summary>
    public static TheoryData<bool, bool> Modes =>
        new() { { false, false }, { false, true }, { true, false }, { true, true } };

    [Theory]
    [MemberData(nameof(Modes))]
    public void TestCompareBytesMixedSegments(bool offHeap1, bool offHeap2) =>
        RunWithSegments(offHeap1, offHeap2, PageSize, MemorySegmentTestBase.AssertCompareBytes);

    [Theory]
    [MemberData(nameof(Modes))]
    public void TestSwapBytesMixedSegments(bool offHeap1, bool offHeap2) =>
        RunWithSegments(offHeap1, offHeap2, PageSize / 2, MemorySegmentTestBase.AssertSwapBytes);

    [Theory]
    [MemberData(nameof(Modes))]
    public void TestCopyMixedSegments(bool offHeap1, bool offHeap2) =>
        RunWithSegments(offHeap1, offHeap2, PageSize, TestCopy);

    private static void TestCopy(MemorySegment seg1, MemorySegment seg2, Random random)
    {
        byte[] expected = new byte[PageSize];
        byte[] actual = new byte[PageSize];

        // zero out the memory
        seg1.Put(0, expected);
        seg2.Put(0, expected);

        for (int i = 0; i < 40; i++)
        {
            int numBytes = random.Next(PageSize / 20);
            byte[] bytes = new byte[numBytes];
            random.NextBytes(bytes);

            int thisPos = random.Next(PageSize - numBytes);
            int otherPos = random.Next(PageSize - numBytes);

            // track what we expect
            Array.Copy(bytes, 0, expected, otherPos, numBytes);

            seg1.Put(thisPos, bytes);
            seg1.CopyTo(thisPos, seg2, otherPos, numBytes);
            Assert.True(seg1.EqualTo(seg2, thisPos, otherPos, numBytes));
        }

        seg2.Get(0, actual);
        Assert.Equal(expected, actual);

        // test out of bound conditions
        int[] validOffsets = [0, 1, PageSize / 10 * 9];
        int[] invalidOffsets = [-1, PageSize + 1, -PageSize, int.MaxValue, int.MinValue];
        int[] validLengths = [0, 1, PageSize / 10, PageSize];
        int[] invalidLengths = [-1, -PageSize, PageSize + 1, int.MaxValue, int.MinValue];

        AssertOutOfBounds(validOffsets, validOffsets, invalidLengths);
        AssertOutOfBounds(validOffsets, invalidOffsets, validLengths);
        AssertOutOfBounds(invalidOffsets, validOffsets, validLengths);
        AssertOutOfBounds(invalidOffsets, invalidOffsets, validLengths);

        // failed copies do not change anything
        seg2.Get(0, actual);
        Assert.Equal(expected, actual);

        void AssertOutOfBounds(int[] offsets1, int[] offsets2, int[] lengths)
        {
            foreach (int off1 in offsets1)
            {
                foreach (int off2 in offsets2)
                {
                    foreach (int len in lengths)
                    {
                        Assert.Throws<IndexOutOfRangeException>(() => seg1.CopyTo(off1, seg2, off2, len));
                        Assert.Throws<IndexOutOfRangeException>(() => seg2.CopyTo(off1, seg1, off2, len));
                    }
                }
            }
        }
    }

    private static void RunWithSegments(
        bool offHeap1, bool offHeap2, int size2, Action<MemorySegment, MemorySegment, Random> test)
    {
        MemorySegment seg1 = Allocate(offHeap1, PageSize);
        MemorySegment seg2 = Allocate(offHeap2, size2);
        try
        {
            test(seg1, seg2, new Random(42));
        }
        finally
        {
            seg1.Free();
            seg2.Free();
        }

        static MemorySegment Allocate(bool offHeap, int size) =>
            offHeap
                ? MemorySegmentFactory.AllocateUnpooledOffHeapMemory(size)
                : MemorySegmentFactory.AllocateUnpooledSegment(size);
    }
}
