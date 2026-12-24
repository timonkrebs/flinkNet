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

using System.Runtime.InteropServices;
using FlinkNet.Core.Memory;
using Xunit;

namespace FlinkNet.Tests.Core.Memory;

/// <summary>
/// Tests for the <see cref="MemorySegment"/> in off-heap mode.
///
/// <para>PORT NOTE: Java has a class for direct and one for unsafe memory, which are the same in the
/// port.</para>
/// </summary>
public class OffHeapMemorySegmentTest : MemorySegmentTestBase
{
    protected override MemorySegment Allocate(int size, object? owner) =>
        MemorySegmentFactory.AllocateUnpooledOffHeapMemory(size, owner);

    [Fact]
    public void TestOffHeapSegmentSpecifics()
    {
        MemorySegment segment = CreateSegment(411);

        Assert.False(segment.IsFreed);
        Assert.True(segment.IsOffHeap);
        Assert.Equal(411, segment.Size);
        Assert.Throws<InvalidOperationException>(() => segment.GetArray());
        Assert.Null(segment.GetHeapMemory());

        segment.AsSpan(3, 4).Fill(1);
        byte[] actual = new byte[6];
        Marshal.Copy(segment.GetAddress() + 2, actual, 0, 6);
        Assert.Equal<byte[]>([0, 1, 1, 1, 1, 0], actual);

        segment.Free();
        Assert.Throws<InvalidOperationException>(() => segment.GetAddress());
    }

    /// <summary>New memory contains zeros, even if a freed segment has used it before.</summary>
    [Fact]
    public void TestNewMemoryIsCleared()
    {
        for (int i = 0; i < 100; i++)
        {
            MemorySegment segment = CreateSegment(64);
            Assert.False(segment.AsSpan(0, 64).ContainsAnyExcept((byte)0));
            segment.AsSpan(0, 64).Fill(0xFF);
            segment.Free();
        }
    }

    /// <summary>If threads free a segment at the same time, only one of them releases the memory. The
    /// others report that the segment has already been freed.
    ///
    /// <para>PORT NOTE: this is Java's test that the cleaner runs only once.</para></summary>
    [Fact]
    public void TestConcurrentFreeReleasesOnce()
    {
        const int threadCount = 4;
        for (int round = 0; round < 200; round++)
        {
            MemorySegment segment = CreateSegment(64);
            int successes = 0;
            using var barrier = new Barrier(threadCount);
            var threads = Enumerable.Range(0, threadCount)
                .Select(_ => new Thread(() =>
                {
                    barrier.SignalAndWait();
                    try
                    {
                        segment.Free();
                        Interlocked.Increment(ref successes);
                    }
                    catch (InvalidOperationException)
                    {
                    }
                }))
                .ToList();
            threads.ForEach(t => t.Start());
            threads.ForEach(t => t.Join());

            Assert.Equal(1, successes);
            Assert.True(segment.IsFreed);
        }
    }
}
