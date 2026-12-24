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

/// <summary>Tests that check that very small segments work and that they do not allow accesses beyond their
/// end.</summary>
public class MemorySegmentUndersizedTest
{
    [Fact]
    public void TestZeroSizeHeapSegment() => TestSegment(MemorySegmentFactory.AllocateUnpooledSegment(0));

    [Fact]
    public void TestZeroSizeOffHeapSegment() =>
        TestSegment(MemorySegmentFactory.AllocateUnpooledOffHeapMemory(0));

    [Fact]
    public void TestSizeOneHeapSegment() => TestSegment(MemorySegmentFactory.AllocateUnpooledSegment(1));

    [Fact]
    public void TestSizeOneOffHeapSegment() =>
        TestSegment(MemorySegmentFactory.AllocateUnpooledOffHeapMemory(1));

    private static void TestSegment(MemorySegment segment)
    {
        foreach (int index in new[] { 0, 1, -1, 8, -8, int.MaxValue, int.MinValue })
        {
            foreach ((int size, Action<MemorySegment, int> access) in MemorySegmentAccess.SingleValues)
            {
                if (index != 0 || size > segment.Size)
                {
                    Assert.Throws<IndexOutOfRangeException>(() => access(segment, index));
                }
            }

            Assert.Throws<IndexOutOfRangeException>(() => segment.Put(index, new byte[7]));
            Assert.Throws<IndexOutOfRangeException>(() => segment.Get(index, new byte[7]));
            Assert.Throws<IndexOutOfRangeException>(() => segment.Put(index, new byte[7], 2, 3));
            Assert.Throws<IndexOutOfRangeException>(() => segment.Get(index, new byte[7], 2, 3));
            Assert.Throws<IndexOutOfRangeException>(() => segment.AsSpan(index, 3));
        }

        // an empty range at the end is valid
        Assert.Equal(0, segment.AsSpan(segment.Size, 0).Length);
        segment.Put(segment.Size, []);
        segment.Get(segment.Size, []);

        segment.Free();
    }
}
