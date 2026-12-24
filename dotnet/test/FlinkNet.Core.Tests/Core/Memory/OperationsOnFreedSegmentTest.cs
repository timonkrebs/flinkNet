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
/// Various tests with freed memory segments for <see cref="MemorySegment"/> (in both heap and off-heap
/// modes).
/// </summary>
public class OperationsOnFreedSegmentTest
{
    private const int PageSize = 4321;

    [Fact]
    public void TestSingleSegmentOperationsHeapSegment()
    {
        foreach (MemorySegment segment in CreateTestSegments())
        {
            segment.Free();
            Assert.True(segment.IsFreed);

            foreach (int index in OffsetsToTest)
            {
                foreach ((int _, Action<MemorySegment, int> access) in MemorySegmentAccess.SingleValues)
                {
                    Assert.Throws<InvalidOperationException>(() => access(segment, index));
                }

                byte[] array = new byte[55];
                Assert.Throws<InvalidOperationException>(() => segment.Get(index, array));
                Assert.Throws<InvalidOperationException>(() => segment.Put(index, array));
                Assert.Throws<InvalidOperationException>(() => segment.Get(index, array, 3, 17));
                Assert.Throws<InvalidOperationException>(() => segment.Put(index, array, 3, 17));
                Assert.Throws<InvalidOperationException>(() => segment.AsSpan(index, 17));
            }
        }
    }

    [Fact]
    public void TestCompare() =>
        TestAliveVsFree(
            [1, PageSize, int.MaxValue],
            (seg1, off1, seg2, off2, len) =>
            {
                seg1.Compare(seg2, off1, off2, len);
            });

    [Fact]
    public void TestEqualTo() =>
        TestAliveVsFree(
            [1, PageSize, int.MaxValue],
            (seg1, off1, seg2, off2, len) =>
            {
                seg1.EqualTo(seg2, off1, off2, len);
            });

    [Fact]
    public void TestCopyTo() =>
        TestAliveVsFree(
            [0, .. LengthsToTest], (seg1, off1, seg2, off2, len) => seg1.CopyTo(off1, seg2, off2, len));

    [Fact]
    public void TestSwap()
    {
        byte[] swapBuffer = new byte[PageSize];
        TestAliveVsFree(
            [0, .. LengthsToTest],
            (seg1, off1, seg2, off2, len) => seg1.SwapBytes(swapBuffer, seg2, off1, off2, len));
    }

    private static int[] OffsetsToTest => [0, 1, -1, PageSize, -PageSize, int.MaxValue, int.MinValue];

    private static int[] LengthsToTest => [1, -1, PageSize, -PageSize, int.MaxValue, int.MinValue];

    private static MemorySegment[] CreateTestSegments() =>
        [
            MemorySegmentFactory.Wrap(new byte[PageSize]),
            MemorySegmentFactory.AllocateUnpooledOffHeapMemory(PageSize),
        ];

    /// <summary>Tests an operation on two segments, of which at least one has been freed.</summary>
    private static void TestAliveVsFree(
        int[] lengths, Action<MemorySegment, int, MemorySegment, int, int> operation)
    {
        MemorySegment[] alive = CreateTestSegments();
        MemorySegment[] free = CreateTestSegments();
        foreach (MemorySegment segment in free)
        {
            segment.Free();
        }

        foreach (MemorySegment seg1 in alive.Concat(free))
        {
            foreach (MemorySegment seg2 in alive.Concat(free))
            {
                if (seg1.IsFreed || seg2.IsFreed)
                {
                    AssertFails(seg1, seg2);
                }
            }
        }

        foreach (MemorySegment segment in alive)
        {
            Assert.False(segment.AsSpan(0, PageSize).ContainsAnyExcept((byte)0));
            segment.Free();
        }

        void AssertFails(MemorySegment seg1, MemorySegment seg2)
        {
            foreach (int off1 in OffsetsToTest)
            {
                foreach (int off2 in OffsetsToTest)
                {
                    foreach (int len in lengths)
                    {
                        Exception exception =
                            Assert.ThrowsAny<Exception>(() => operation(seg1, off1, seg2, off2, len));
                        Assert.True(
                            exception is InvalidOperationException or IndexOutOfRangeException,
                            exception.ToString());
                    }
                }
            }

            // if the ranges are valid, the exception tells that the segment has been freed
            Assert.Throws<InvalidOperationException>(() => operation(seg1, 0, seg2, 1, 1));
        }
    }
}
