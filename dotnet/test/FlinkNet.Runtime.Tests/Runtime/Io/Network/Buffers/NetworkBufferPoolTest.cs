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

using System.Collections.Concurrent;
using System.Diagnostics;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Tests.TestUtils.Logging;
using Microsoft.Extensions.Logging;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Buffers;

/// <summary>Tests for <see cref="NetworkBufferPool"/>.</summary>
public class NetworkBufferPoolTest
{
    private const int BufferSize = 128;

    private const int NumBuffers = 10;

    [Fact]
    public void TestCreatePoolAfterDestroy()
    {
        var globalPool = new NetworkBufferPool(NumBuffers, BufferSize);
        Assert.Equal(0, globalPool.NumberOfRegisteredBufferPools);

        globalPool.Destroy();

        Assert.True(globalPool.IsDestroyed);

        Assert.Throws<InvalidOperationException>(() => globalPool.CreateBufferPool(2, 2));
        Assert.Throws<InvalidOperationException>(() => globalPool.CreateBufferPool(2, 10));
        Assert.Throws<InvalidOperationException>(() => globalPool.CreateBufferPool(2, int.MaxValue));
        Assert.Throws<InvalidOperationException>(() => globalPool.RequestUnpooledMemorySegments(1));
        Assert.Throws<InvalidOperationException>(() => globalPool.RequestUnpooledMemorySegments(0));
    }

    [Fact]
    public void TestMemoryUsageInTheContextOfMemoryPoolCreation()
    {
        var globalPool = new NetworkBufferPool(NumBuffers, BufferSize);

        Assert.Equal(NumBuffers, globalPool.TotalNumberOfMemorySegments);
        Assert.Equal(NumBuffers, globalPool.NumberOfAvailableMemorySegments);
        Assert.Equal(0, globalPool.NumberOfUsedMemorySegments);

        Assert.Equal(NumBuffers * BufferSize, globalPool.TotalMemory);
        Assert.Equal(NumBuffers * BufferSize, globalPool.AvailableMemory);
        Assert.Equal(0, globalPool.UsedMemory);
    }

    [Fact]
    public void TestMemoryUsageInTheContextOfMemorySegmentAllocation()
    {
        var globalPool = new NetworkBufferPool(NumBuffers, BufferSize);

        MemorySegment? segment = globalPool.RequestPooledMemorySegment();
        Assert.NotNull(segment);
        Assert.Equal(BufferSize, segment.Size);

        Assert.Equal(NumBuffers, globalPool.TotalNumberOfMemorySegments);
        Assert.Equal(NumBuffers - 1, globalPool.NumberOfAvailableMemorySegments);
        Assert.Equal(1, globalPool.NumberOfUsedMemorySegments);

        Assert.Equal(NumBuffers * BufferSize, globalPool.TotalMemory);
        Assert.Equal((NumBuffers - 1) * BufferSize, globalPool.AvailableMemory);
        Assert.Equal(BufferSize, globalPool.UsedMemory);
    }

    [Fact]
    public void TestMemoryUsageInTheContextOfMemoryPoolDestruction()
    {
        var globalPool = new NetworkBufferPool(NumBuffers, BufferSize);

        globalPool.Destroy();

        Assert.Equal(0, globalPool.TotalNumberOfMemorySegments);
        Assert.Equal(0, globalPool.NumberOfAvailableMemorySegments);
        Assert.Equal(0, globalPool.NumberOfUsedMemorySegments);

        Assert.Equal(0, globalPool.TotalMemory);
        Assert.Equal(0, globalPool.AvailableMemory);
        Assert.Equal(0, globalPool.UsedMemory);
    }

    [Fact]
    public void TestDestroyAll()
    {
        var globalPool = new NetworkBufferPool(NumBuffers, BufferSize);

        IBufferPool fixedPool = globalPool.CreateBufferPool(2, 2);
        IBufferPool boundedPool = globalPool.CreateBufferPool(1, 1);
        IBufferPool nonFixedPool = globalPool.CreateBufferPool(5, int.MaxValue);
        IBufferPool[] pools = [fixedPool, boundedPool, nonFixedPool];

        Assert.Equal([2, 1, 5], pools.Select(pool => pool.NumberOfRequiredMemorySegments));
        Assert.Equal(3, globalPool.NumberOfRegisteredBufferPools);
        Assert.Equal(NumBuffers, globalPool.CountBuffers());

        // actually, the buffer pool sizes may be different due to rounding and based on the internal order of
        // the buffer pools - the total number of retrievable buffers should be equal to the number of buffers
        // in the NetworkBufferPool though
        var buffers = new List<IBuffer>();
        for (int i = 0; i < NumBuffers; ++i)
        {
            IBuffer? buffer = pools
                .Select(pool => pool.RequestBuffer())
                .FirstOrDefault(buffer => buffer is not null);
            Assert.NotNull(buffer);
            Assert.NotNull(buffer.MemorySegment);
            buffers.Add(buffer);
        }

        Assert.All(pools, pool => Assert.Null(pool.RequestBuffer()));

        // destroy all allocated ones
        globalPool.DestroyAllBufferPools();

        // check the destroyed status
        Assert.False(globalPool.IsDestroyed);
        Assert.All(pools, pool => Assert.True(pool.IsDestroyed));

        Assert.Equal(0, globalPool.NumberOfRegisteredBufferPools);

        // buffers are not yet recycled
        Assert.Equal(0, globalPool.NumberOfAvailableMemorySegments);

        // the recycled buffers should go to the global pool
        buffers.ForEach(buffer => buffer.RecycleBuffer());
        Assert.Equal(NumBuffers, globalPool.NumberOfAvailableMemorySegments);

        // can request no more buffers
        Assert.All(pools, pool => Assert.Throws<CancelTaskException>(pool.RequestBuffer));

        // can create a new pool now
        Assert.NotNull(globalPool.CreateBufferPool(10, int.MaxValue));
    }

    /// <summary>Tests <see cref="NetworkBufferPool.RequestUnpooledMemorySegments"/> with the
    /// <see cref="NetworkBufferPool"/> currently containing the number of required free segments.</summary>
    [Fact]
    public void TestRequestMemorySegmentsLessThanTotalBuffers()
    {
        var globalPool = new NetworkBufferPool(NumBuffers, BufferSize);

        IReadOnlyCollection<MemorySegment> memorySegments =
            globalPool.RequestUnpooledMemorySegments(NumBuffers / 2);
        Assert.Equal(NumBuffers / 2, memorySegments.Count);

        globalPool.RecycleUnpooledMemorySegments(memorySegments);
        Assert.Equal(NumBuffers, globalPool.NumberOfAvailableMemorySegments);
        globalPool.Destroy();
    }

    /// <summary>Tests <see cref="NetworkBufferPool.RequestUnpooledMemorySegments"/> with the number of
    /// required buffers exceeding the capacity of <see cref="NetworkBufferPool"/>.</summary>
    [Fact]
    public void TestRequestMemorySegmentsMoreThanTotalBuffers()
    {
        var globalPool = new NetworkBufferPool(NumBuffers, BufferSize);

        Assert.Throws<IOException>(() => globalPool.RequestUnpooledMemorySegments(NumBuffers + 1));
        Assert.Equal(NumBuffers, globalPool.NumberOfAvailableMemorySegments);
        globalPool.Destroy();
    }

    /// <summary>Tests <see cref="NetworkBufferPool.RequestUnpooledMemorySegments"/> with the total number of
    /// allocated buffers for several requests exceeding the capacity of
    /// <see cref="NetworkBufferPool"/>.</summary>
    [Fact]
    public void TestInsufficientNumberOfBuffers()
    {
        const int numberOfSegmentsToRequest = 5;

        var globalPool = new NetworkBufferPool(numberOfSegmentsToRequest, BufferSize);
        // the global pool should be in available state initially
        Assert.True(globalPool.GetAvailableFuture().IsCompleted);

        // request 5 segments
        IReadOnlyCollection<MemorySegment> segments1 =
            globalPool.RequestUnpooledMemorySegments(numberOfSegmentsToRequest);
        Assert.False(globalPool.GetAvailableFuture().IsCompleted);
        Assert.Equal(numberOfSegmentsToRequest, segments1.Count);

        // request only 1 segment
        var exception = Assert.Throws<IOException>(() => globalPool.RequestUnpooledMemorySegments(1));
        Assert.Contains(
            "Insufficient number of network buffers", exception.Message, StringComparison.Ordinal);

        // recycle 5 segments
        Task availableFuture = globalPool.GetAvailableFuture();
        globalPool.RecycleUnpooledMemorySegments(segments1);
        Assert.True(availableFuture.IsCompleted);

        IReadOnlyCollection<MemorySegment> segments2 =
            globalPool.RequestUnpooledMemorySegments(numberOfSegmentsToRequest);
        Assert.False(globalPool.GetAvailableFuture().IsCompleted);
        Assert.Equal(numberOfSegmentsToRequest, segments2.Count);
        globalPool.Destroy();
    }

    [Fact]
    public void TestEmptyPoolSegmentsUsage()
    {
        var globalPool = new NetworkBufferPool(0, BufferSize);
        Assert.Equal(0, globalPool.EstimatedRequestedSegmentsUsage);
        globalPool.Destroy();
    }

    [Fact]
    public void TestSegmentsUsage()
    {
        using var logging = new LoggerAuditing(typeof(NetworkBufferPool), LogLevel.Warning);
        var globalPool = new NetworkBufferPool(50, BufferSize);

        IBufferPool bufferPool1 = globalPool.CreateBufferPool(10, 20);
        Assert.Equal(20, globalPool.EstimatedNumberOfRequestedMemorySegments);
        Assert.Equal(40, globalPool.EstimatedRequestedSegmentsUsage);
        Assert.Null(globalPool.GetUsageWarning());

        globalPool.CreateBufferPool(5, int.MaxValue);
        Assert.Equal(30, globalPool.EstimatedNumberOfRequestedMemorySegments);
        Assert.Equal(60, globalPool.EstimatedRequestedSegmentsUsage);
        Assert.Null(globalPool.GetUsageWarning());

        globalPool.CreateBufferPool(10, 30);
        Assert.Equal(60, globalPool.EstimatedNumberOfRequestedMemorySegments);
        Assert.Equal(120, globalPool.EstimatedRequestedSegmentsUsage);
        Assert.Equal(
            "Memory usage [120%] is too high to satisfy all of the requests. "
                + "This can severely impact network throughput. "
                + "Please consider increasing available network memory, "
                + "or decreasing configured size of network buffer pools. ("
                + "totalMemory=6.250kb (6400 bytes), "
                + "requestedMemory=7.500kb (7680 bytes), "
                + "missingMemory=1.250kb (1280 bytes))",
            globalPool.GetUsageWarning());
        Assert.Null(globalPool.GetUsageWarning());

        IBufferPool bufferPool2 = globalPool.CreateBufferPool(10, 20);
        Assert.Equal(80, globalPool.EstimatedNumberOfRequestedMemorySegments);
        Assert.Equal(160, globalPool.EstimatedRequestedSegmentsUsage);
        Assert.Equal(
            "Memory usage [160%] is too high to satisfy all of the requests. "
                + "This can severely impact network throughput. "
                + "Please consider increasing available network memory, "
                + "or decreasing configured size of network buffer pools. ("
                + "totalMemory=6.250kb (6400 bytes), "
                + "requestedMemory=10.000kb (10240 bytes), "
                + "missingMemory=3.750kb (3840 bytes))",
            globalPool.GetUsageWarning());

        bufferPool2.LazyDestroy();
        bufferPool1.LazyDestroy();
        Assert.Equal(40, globalPool.EstimatedNumberOfRequestedMemorySegments);
        Assert.Equal(40 * 128, globalPool.EstimatedRequestedMemory);
        Assert.Equal(80, globalPool.EstimatedRequestedSegmentsUsage);

        Assert.DoesNotContain("Memory usage [80%] went back to normal", logging.Messages);
        globalPool.MaybeLogUsageWarning();
        Assert.Contains("Memory usage [80%] went back to normal", logging.Messages);
        Assert.Null(globalPool.GetUsageWarning());

        // not in Java: a warning is due as soon as all the memory is needed
        globalPool.CreateBufferPool(10, 10);
        Assert.Equal(100, globalPool.EstimatedRequestedSegmentsUsage);
        Assert.StartsWith("Memory usage [100%] is too high", globalPool.GetUsageWarning());

        globalPool.DestroyAllBufferPools();
        globalPool.Destroy();
    }

    /// <summary>Tests <see cref="NetworkBufferPool.RequestUnpooledMemorySegments"/> with the invalid argument
    /// to cause exception.</summary>
    [Fact]
    public void TestRequestMemorySegmentsWithInvalidArgument()
    {
        var globalPool = new NetworkBufferPool(NumBuffers, BufferSize);
        // the number of requested buffers should be non-negative
        Assert.Throws<ArgumentException>(() => globalPool.RequestUnpooledMemorySegments(-1));
        Assert.Empty(globalPool.RequestUnpooledMemorySegments(0));
        globalPool.Destroy();

        Assert.Throws<ArgumentException>(() => new NetworkBufferPool(1, 1, TimeSpan.Zero));
    }

    /// <summary>Tests <see cref="NetworkBufferPool.RequestUnpooledMemorySegments"/> with the
    /// <see cref="NetworkBufferPool"/> currently not containing the number of required free segments
    /// (currently occupied by a buffer pool).</summary>
    [Fact]
    public void TestRequestMemorySegmentsWithBuffersTaken()
    {
        var networkBufferPool = new NetworkBufferPool(NumBuffers, BufferSize);
        IBufferPool lbp1 = networkBufferPool.CreateBufferPool(NumBuffers / 2, NumBuffers);

        // take all buffers (more than the minimum required)
        var buffers = new List<IBuffer>(NumBuffers);
        for (int i = 0; i < NumBuffers; ++i)
        {
            IBuffer? buffer = lbp1.RequestBuffer();
            Assert.NotNull(buffer);
            buffers.Add(buffer);
        }

        // RequestUnpooledMemorySegments() below will wait for buffers this will make sure that enough buffers
        // are freed eventually for it to continue
        IReadOnlyCollection<MemorySegment> memorySegments = [];
        TestThread request = TestThread.Start(
            () => memorySegments = networkBufferPool.RequestUnpooledMemorySegments(NumBuffers / 2));
        request.WaitUntilWaiting();
        buffers.ForEach(buffer => buffer.RecycleBuffer());

        request.Sync();
        Assert.Equal(NumBuffers / 2, memorySegments.Distinct().Count());

        lbp1.LazyDestroy();
        networkBufferPool.RecycleUnpooledMemorySegments(memorySegments);
        Assert.Equal(NumBuffers, networkBufferPool.NumberOfAvailableMemorySegments);
        networkBufferPool.Destroy();
    }

    /// <summary>Tests <see cref="NetworkBufferPool.RequestUnpooledMemorySegments"/>, verifying it may be
    /// aborted in case of a concurrent <see cref="NetworkBufferPool.Destroy"/> call.</summary>
    [Fact]
    public void TestRequestMemorySegmentsInterruptable()
    {
        var globalPool = new NetworkBufferPool(NumBuffers, BufferSize);
        MemorySegment? segment = globalPool.RequestPooledMemorySegment();
        Assert.NotNull(segment);

        TestThread asyncRequest = TestThread.Start(() => globalPool.RequestUnpooledMemorySegments(10));
        asyncRequest.WaitUntilWaiting();

        globalPool.Destroy();
        segment.Free();

        var exception = Assert.Throws<InvalidOperationException>(asyncRequest.Sync);
        Assert.Contains("destroyed", exception.Message, StringComparison.Ordinal);
    }

    /// <summary>Tests <see cref="NetworkBufferPool.RequestUnpooledMemorySegments"/>, verifying it may be
    /// aborted and remains in a defined state even if the waiting is interrupted.</summary>
    [Fact]
    public void TestRequestMemorySegmentsInterruptable2()
    {
        var globalPool = new NetworkBufferPool(NumBuffers, BufferSize);
        MemorySegment? segment = globalPool.RequestPooledMemorySegment();
        Assert.NotNull(segment);

        TestThread asyncRequest = TestThread.Start(() => globalPool.RequestUnpooledMemorySegments(10));
        asyncRequest.WaitUntilWaiting();

        asyncRequest.Interrupt();
        Assert.Throws<ThreadInterruptedException>(asyncRequest.Sync);
        Assert.Equal(NumBuffers - 1, globalPool.NumberOfAvailableMemorySegments);

        globalPool.RecyclePooledMemorySegment(segment);

        // test indirectly for the number of required buffers being correct:
        // -> creating a new buffer pool should not fail
        globalPool.CreateBufferPool(10, 10);
        globalPool.Destroy();
    }

    /// <summary>Not in Java: a waiting request gets a segment as soon as it is recycled, and not only with
    /// its next regular check after two seconds.</summary>
    [Fact]
    public void TestRecycledSegmentsWakeUpRequest()
    {
        const int numberOfRequests = 10;
        var globalPool = new NetworkBufferPool(1, BufferSize);
        MemorySegment segment = globalPool.RequestPooledMemorySegment()!;

        var stopwatch = Stopwatch.StartNew();
        for (int i = 0; i < numberOfRequests; i++)
        {
            TestThread request = TestThread.Start(
                () => globalPool.RecycleUnpooledMemorySegments(globalPool.RequestUnpooledMemorySegments(1)));
            request.WaitUntilWaiting();

            globalPool.RecyclePooledMemorySegment(segment);
            request.Sync();
            segment = globalPool.RequestPooledMemorySegment()!;
        }

        Assert.InRange(stopwatch.Elapsed, TimeSpan.Zero, TimeSpan.FromSeconds(numberOfRequests));
        globalPool.RecyclePooledMemorySegment(segment);
        globalPool.Destroy();
    }

    /// <summary>Tests <see cref="NetworkBufferPool.RequestUnpooledMemorySegments"/> and verifies it will end
    /// exceptionally when failing to acquire all the segments in the specific timeout.</summary>
    [Fact]
    public void TestRequestMemorySegmentsTimeout()
    {
        var globalPool = new NetworkBufferPool(NumBuffers, BufferSize, TimeSpan.FromMilliseconds(50));

        IBufferPool localBufferPool = globalPool.CreateBufferPool(1, NumBuffers);
        for (int i = 0; i < NumBuffers; ++i)
        {
            localBufferPool.RequestBuffer();
        }

        Assert.Equal(0, globalPool.NumberOfAvailableMemorySegments);

        var exception = Assert.Throws<IOException>(() => globalPool.RequestUnpooledMemorySegments(2));
        Assert.Equal(
            "Timeout triggered when requesting exclusive buffers: The total number of network buffers is "
                + "currently set to 10 of 128 bytes each. You can increase this number by setting the "
                + "configuration keys 'taskmanager.memory.network.fraction', "
                + "'taskmanager.memory.network.min', and 'taskmanager.memory.network.max',  or you may "
                + "increase the timeout which is 50ms by setting the key "
                + "'taskmanager.network.memory.buffers-request-timeout'.",
            exception.Message);
        Assert.Equal(NumBuffers, localBufferPool.NumBuffers);
        globalPool.Destroy();
    }

    /// <summary>Tests <see cref="NetworkBufferPool.IsAvailable"/>, verifying that the buffer availability is
    /// correctly maintained after memory segments are requested by
    /// <see cref="NetworkBufferPool.RequestPooledMemorySegment"/> and recycled by
    /// <see cref="NetworkBufferPool.RecyclePooledMemorySegment"/>.</summary>
    [Fact]
    public void TestIsAvailableOrNotAfterRequestAndRecycleSingleSegment()
    {
        var globalPool = new NetworkBufferPool(2, BufferSize);

        // the global pool should be in available state initially
        Assert.True(globalPool.IsAvailable());

        // request the first segment
        MemorySegment segment1 = globalPool.RequestPooledMemorySegment()!;
        Assert.True(globalPool.IsAvailable());

        // request the second segment
        MemorySegment segment2 = globalPool.RequestPooledMemorySegment()!;
        Assert.False(globalPool.IsAvailable());
        Assert.Null(globalPool.RequestPooledMemorySegment());

        Task availableFuture = globalPool.GetAvailableFuture();

        // not in Java: without a segment, nothing changes
        globalPool.RecycleUnpooledMemorySegments([]);
        Assert.False(globalPool.IsAvailable());

        // recycle the first segment
        globalPool.RecyclePooledMemorySegment(segment1);
        Assert.True(availableFuture.IsCompleted);
        Assert.True(globalPool.IsAvailable());

        // recycle the second segment
        globalPool.RecyclePooledMemorySegment(segment2);
        Assert.True(globalPool.IsAvailable());
        globalPool.Destroy();
    }

    /// <summary>Tests <see cref="NetworkBufferPool.IsAvailable"/>, verifying that the buffer availability is
    /// correctly maintained after memory segments are requested by
    /// <see cref="NetworkBufferPool.RequestUnpooledMemorySegments"/> and recycled by
    /// <see cref="NetworkBufferPool.RecycleUnpooledMemorySegments"/>.</summary>
    [Fact]
    public void TestIsAvailableOrNotAfterRequestAndRecycleMultiSegments()
    {
        const int numberOfSegmentsToRequest = 5;

        var globalPool = new NetworkBufferPool(2 * numberOfSegmentsToRequest, BufferSize);

        // the global pool should be in available state initially
        Assert.True(globalPool.IsAvailable());

        // request 5 segments
        IReadOnlyCollection<MemorySegment> segments1 = Request();
        Assert.True(globalPool.IsAvailable());

        // request another 5 segments
        IReadOnlyCollection<MemorySegment> segments2 = Request();
        Assert.False(globalPool.IsAvailable());

        // recycle 5 segments
        Task availableFuture = globalPool.GetAvailableFuture();
        globalPool.RecycleUnpooledMemorySegments(segments1);
        Assert.True(availableFuture.IsCompleted);

        // request another 5 segments
        IReadOnlyCollection<MemorySegment> segments3 = Request();
        Assert.False(globalPool.IsAvailable());

        // recycle another 5 segments
        globalPool.RecycleUnpooledMemorySegments(segments2);
        Assert.True(globalPool.IsAvailable());

        // recycle the last 5 segments
        globalPool.RecycleUnpooledMemorySegments(segments3);
        Assert.True(globalPool.IsAvailable());
        globalPool.Destroy();

        IReadOnlyCollection<MemorySegment> Request()
        {
            IReadOnlyCollection<MemorySegment> segments =
                globalPool.RequestUnpooledMemorySegments(numberOfSegmentsToRequest);
            Assert.Equal(numberOfSegmentsToRequest, segments.Count);
            return segments;
        }
    }

    /// <summary>Tests that blocking request of multi local buffer pools can be fulfilled by recycled segments
    /// to the global network buffer pool.</summary>
    [Fact]
    public void TestBlockingRequestFromMultiLocalBufferPool()
    {
        const int localPoolRequiredSize = 5;
        const int localPoolMaxSize = 10;
        const int numLocalBufferPool = 2;
        const int numberOfSegmentsToRequest = 10;
        const int numBuffers = numLocalBufferPool * localPoolMaxSize;

        var globalPool = new NetworkBufferPool(numBuffers, BufferSize);

        // create local buffer pools
        var localBufferPools = new List<IBufferPool>(numLocalBufferPool);
        for (int i = 0; i < numLocalBufferPool; ++i)
        {
            localBufferPools.Add(globalPool.CreateBufferPool(localPoolRequiredSize, localPoolMaxSize));
        }
        Assert.All(localBufferPools, localPool => Assert.True(localPool.IsAvailable()));

        // request some segments from the global pool in two different ways
        var segments = new List<MemorySegment>();
        for (int i = 0; i < numberOfSegmentsToRequest - 1; ++i)
        {
            segments.Add(globalPool.RequestPooledMemorySegment()!);
        }
        IReadOnlyCollection<MemorySegment> exclusiveSegments =
            globalPool.RequestUnpooledMemorySegments(globalPool.NumberOfAvailableMemorySegments - 1);
        Assert.True(globalPool.IsAvailable());
        Assert.All(localBufferPools, localPool => Assert.True(localPool.IsAvailable()));

        // blocking request buffers form local buffer pools
        var segmentsRequested = new ConcurrentQueue<BufferBuilder>();
        List<TestThread> threads = localBufferPools
            .Select(localPool => TestThread.Start(() =>
            {
                for (int num = localPoolMaxSize; num > 0; --num)
                {
                    segmentsRequested.Enqueue(localPool.RequestBufferBuilderBlocking());
                }
            }))
            .ToList();

        // wait until all available buffers are requested
        threads.ForEach(thread => thread.WaitUntilWaiting());
        Assert.True(
            SpinWait.SpinUntil(
                () => segmentsRequested.Count + segments.Count + exclusiveSegments.Count == numBuffers,
                TimeSpan.FromSeconds(60)));

        Task globalPoolAvailableFuture = globalPool.GetAvailableFuture();
        Assert.False(globalPoolAvailableFuture.IsCompleted);

        List<Task> localPoolAvailableFutures =
            localBufferPools.Select(localPool => localPool.GetAvailableFuture()).ToList();
        Assert.All(localPoolAvailableFutures, future => Assert.False(future.IsCompleted));

        // recycle the previously requested segments
        segments.ForEach(globalPool.RecyclePooledMemorySegment);
        globalPool.RecycleUnpooledMemorySegments(exclusiveSegments);

        Assert.True(globalPoolAvailableFuture.IsCompleted);
        Assert.All(localPoolAvailableFutures, future => Assert.True(future.IsCompleted));

        // wait until all blocking buffer requests finish
        threads.ForEach(thread => thread.Sync());

        Assert.Equal(0, globalPool.NumberOfAvailableMemorySegments);
        Assert.False(globalPool.IsAvailable());
        Assert.All(localBufferPools, localPool =>
        {
            Assert.False(localPool.IsAvailable());
            Assert.Equal(localPoolMaxSize, localPool.BestEffortGetNumOfUsedBuffers());
        });

        // recycle all the requested buffers
        foreach (BufferBuilder bufferBuilder in segmentsRequested)
        {
            bufferBuilder.Dispose();
        }
        localBufferPools.ForEach(localPool => localPool.LazyDestroy());
        Assert.Equal(numBuffers, globalPool.NumberOfAvailableMemorySegments);
        globalPool.Destroy();
    }

    [Fact]
    public void TestLogsAllocatedMemory()
    {
        using var logging = new LoggerAuditing(typeof(NetworkBufferPool), LogLevel.Information);

        new NetworkBufferPool(33, 65536).Destroy();

        Assert.Contains(
            "Allocated 2 MB for network buffer pool (number of memory segments: 33, bytes per segment: "
                + "65536).",
            logging.Messages);
    }
}
