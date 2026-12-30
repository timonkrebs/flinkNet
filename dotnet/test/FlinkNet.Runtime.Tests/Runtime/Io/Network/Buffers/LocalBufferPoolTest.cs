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

using FlinkNet.Core.Fs;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Buffers;

/// <summary>Tests for the <see cref="LocalBufferPool"/>.</summary>
public sealed class LocalBufferPoolTest : IDisposable
{
    private const int NumBuffers = 1024;

    private const int MemorySegmentSize = 128;

    private readonly NetworkBufferPool _networkBufferPool = new(NumBuffers, MemorySegmentSize);

    private LocalBufferPool _localBufferPool;

    public LocalBufferPoolTest()
    {
        _localBufferPool = new LocalBufferPool(_networkBufferPool, 1);

        Assert.Equal(1, _localBufferPool.NumberOfAvailableMemorySegments);
    }

    public void Dispose()
    {
        if (!_localBufferPool.IsDestroyed)
        {
            _localBufferPool.LazyDestroy();
        }

        // All buffers have to be returned to the global pool after a test.
        Assert.Equal(NumBuffers, _networkBufferPool.NumberOfAvailableMemorySegments);
        // no other local buffer pools used than the one above, but call just in case
        _networkBufferPool.DestroyAllBufferPools();
        _networkBufferPool.Destroy();
    }

    [Fact]
    public void TestReserveSegments()
    {
        var networkBufferPool = new NetworkBufferPool(2, MemorySegmentSize, TimeSpan.FromMilliseconds(100));
        IBufferPool bufferPool1 = networkBufferPool.CreateBufferPool(1, 2);
        Assert.Throws<ArgumentException>(() => bufferPool1.ReserveSegments(2));

        // request all buffers
        IBuffer[] buffers = [Require(bufferPool1.RequestBuffer()), Require(bufferPool1.RequestBuffer())];

        IBufferPool bufferPool2 = networkBufferPool.CreateBufferPool(1, 10);
        Assert.Throws<IOException>(() => bufferPool2.ReserveSegments(1));
        Assert.False(bufferPool2.IsAvailable());

        foreach (IBuffer buffer in buffers)
        {
            buffer.RecycleBuffer();
        }
        bufferPool1.LazyDestroy();
        bufferPool2.LazyDestroy();

        IBufferPool bufferPool3 = networkBufferPool.CreateBufferPool(2, 10);
        Assert.Equal(1, bufferPool3.NumberOfAvailableMemorySegments);
        bufferPool3.ReserveSegments(2);
        Assert.Equal(2, bufferPool3.NumberOfAvailableMemorySegments);

        bufferPool3.LazyDestroy();
        Assert.Throws<CancelTaskException>(() => bufferPool3.ReserveSegments(1));
        networkBufferPool.Destroy();
    }

    /// <summary>Not in Java: who waits for a buffer is notified if the segments are reserved.</summary>
    [Fact]
    public async Task TestReserveSegmentsMakesAvailable()
    {
        var networkBufferPool = new NetworkBufferPool(2, MemorySegmentSize);
        MemorySegment[] segments =
        [
            networkBufferPool.RequestPooledMemorySegment()!, networkBufferPool.RequestPooledMemorySegment()!,
        ];
        var localBufferPool = new LocalBufferPool(networkBufferPool, 2);
        Task available = localBufferPool.GetAvailableFuture();
        Assert.False(available.IsCompleted);

        TestThread reservation = TestThread.Start(() => localBufferPool.ReserveSegments(2));
        reservation.WaitUntilWaiting();
        foreach (MemorySegment segment in segments)
        {
            // It notifies the local pool, which must wait for the end of the reservation.
            ThreadPool.QueueUserWorkItem(_ => networkBufferPool.RecyclePooledMemorySegment(segment));
        }
        reservation.Sync();

        await available.OrTimeout();
        Assert.Equal(2, localBufferPool.NumberOfAvailableMemorySegments);
        localBufferPool.LazyDestroy();
    }

    /// <summary>Not in Java: several pools wait for the same memory. Those that don't get any have to wait
    /// again.</summary>
    [Fact]
    public void TestSeveralPoolsWaitForMemory()
    {
        const int numberOfPools = 3;
        var networkBufferPool = new NetworkBufferPool(numberOfPools, MemorySegmentSize);
        var segments = new MemorySegment[numberOfPools];
        var pools = new LocalBufferPool[numberOfPools];
        for (int i = 0; i < numberOfPools; i++)
        {
            segments[i] = networkBufferPool.RequestPooledMemorySegment()!;
        }
        for (int i = 0; i < numberOfPools; i++)
        {
            pools[i] = new LocalBufferPool(networkBufferPool, 1);
        }

        for (int i = 0; i < numberOfPools; i++)
        {
            Assert.Equal(i, pools.Count(pool => pool.IsAvailable()));
            networkBufferPool.RecyclePooledMemorySegment(segments[i]);
        }

        Assert.All(pools, pool => Assert.Equal(1, pool.NumberOfAvailableMemorySegments));
        Assert.All(pools, pool => pool.LazyDestroy());
        Assert.Equal(numberOfPools, networkBufferPool.NumberOfAvailableMemorySegments);
    }

    /// <summary>Not in Java: the limits only matter if there are subpartitions.</summary>
    [Fact]
    public void TestLimitsOfSubpartitions()
    {
        var bufferPool = new LocalBufferPool(_networkBufferPool, 1, 1, 0, 0, -1);
        bufferPool.LazyDestroy();

        Assert.Throws<ArgumentException>(() => new LocalBufferPool(_networkBufferPool, 1, 1, 1, 0, 0));
        Assert.Throws<ArgumentException>(() => new LocalBufferPool(_networkBufferPool, 1, 1, 1, 1, -1));
    }

    [Fact]
    public void TestReserveSegmentsAndCancel()
    {
        const int totalSegments = 4;
        const int segmentsToReserve = 2;

        var globalPool = new NetworkBufferPool(totalSegments, MemorySegmentSize);
        IBufferPool localPool1 = globalPool.CreateBufferPool(segmentsToReserve, totalSegments);

        var segments = new List<MemorySegment>();
        for (int i = 0; i < totalSegments; ++i)
        {
            segments.Add(localPool1.RequestMemorySegmentBlocking());
        }

        IBufferPool localPool2 = globalPool.CreateBufferPool(segmentsToReserve, totalSegments);
        // the segment reserve thread will be blocked for no buffer is available
        TestThread reserveThread = TestThread.Start(() => localPool2.ReserveSegments(segmentsToReserve));
        reserveThread.WaitUntilWaiting();

        // the cancel thread can be blocked when redistributing buffers
        TestThread cancelThread = TestThread.Start(() =>
        {
            localPool1.LazyDestroy();
            localPool2.LazyDestroy();
        });

        // it is expected that the segment reserve thread can be cancelled successfully
        reserveThread.Interrupt();
        Assert.Throws<ThreadInterruptedException>(reserveThread.Sync);
        cancelThread.Sync();

        segments.ForEach(localPool1.Recycle);
        localPool1.LazyDestroy();
        Assert.Equal(0, globalPool.NumberOfUsedMemorySegments);
        globalPool.Destroy();
    }

    [Fact]
    public void TestRequestMoreThanAvailable()
    {
        _localBufferPool.SetNumBuffers(NumBuffers);

        var requests = new List<IBuffer>(NumBuffers);
        for (int i = 1; i <= NumBuffers; i++)
        {
            IBuffer? buffer = _localBufferPool.RequestBuffer();

            Assert.Equal(Math.Min(i + 1, NumBuffers), GetNumRequestedFromMemorySegmentPool());
            requests.Add(Require(buffer));
        }

        // One more...
        Assert.Null(_localBufferPool.RequestBuffer());
        Assert.Equal(NumBuffers, GetNumRequestedFromMemorySegmentPool());

        requests.ForEach(buffer => buffer.RecycleBuffer());
    }

    [Fact]
    public void TestSetNumAfterDestroyDoesNotProactivelyFetchSegments()
    {
        _localBufferPool.SetNumBuffers(2);
        Assert.Equal(2, _localBufferPool.NumBuffers);
        Assert.Equal(1, _localBufferPool.NumberOfAvailableMemorySegments);

        _localBufferPool.LazyDestroy();
        _localBufferPool.SetNumBuffers(3);
        Assert.Equal(3, _localBufferPool.NumBuffers);
        Assert.Equal(0, _localBufferPool.NumberOfAvailableMemorySegments);
    }

    [Fact]
    public void TestRecycleAfterDestroy()
    {
        _localBufferPool.SetNumBuffers(NumBuffers);

        List<IBuffer> requests = RequestAllBuffers();

        _localBufferPool.LazyDestroy();

        // All buffers have been requested, but can not be returned yet.
        Assert.Equal(NumBuffers, GetNumRequestedFromMemorySegmentPool());

        // Recycle should return buffers to memory segment pool
        requests.ForEach(buffer => buffer.RecycleBuffer());
    }

    [Theory]
    // requested buffers is equal to small pool size.
    [InlineData(7, 5, 2, 5, 0, 5, 0)]
    // requested buffers is less than small pool size.
    [InlineData(6, 4, 2, 2, 0, 3, 1)]
    // exceed buffers is equal to maxOverdraftBuffers
    [InlineData(7, 5, 2, 7, 2, 5, 0)]
    // exceed buffers is greater than maxOverdraftBuffers
    [InlineData(9, 5, 3, 9, 4, 5, 0)]
    // exceed buffers is less than maxOverdraftBuffers
    [InlineData(7, 5, 4, 7, 2, 5, 0)]
    // decrease pool size with overdraft buffer.
    [InlineData(7, 5, 6, 9, 4, 5, 0)]
    public void TestDecreasePoolSize(
        int largePoolSize,
        int smallPoolSize,
        int maxOverdraftBuffers,
        int numBuffersToRequest,
        int numRequestedOverdraftBuffersAfterDecreasing,
        int numRequestedOrdinaryBuffersAfterDecreasing,
        int numAvailableBuffersAfterDecreasing)
    {
        var bufferPool = new LocalBufferPool(
            _networkBufferPool,
            numberOfRequiredMemorySegments: 4,
            maxNumberOfMemorySegments: 10,
            maxOverdraftBuffersPerGate: maxOverdraftBuffers);

        // set a larger pool size.
        bufferPool.SetNumBuffers(largePoolSize);
        Assert.Equal(largePoolSize, bufferPool.NumBuffers);

        // request buffers.
        var buffers = new List<MemorySegment>();
        for (int i = 0; i < numBuffersToRequest; i++)
        {
            buffers.Add(bufferPool.RequestMemorySegmentBlocking());
        }

        // set a small pool size.
        bufferPool.SetNumBuffers(smallPoolSize);
        Assert.Equal(smallPoolSize, bufferPool.NumBuffers);
        Assert.Equal(
            numRequestedOverdraftBuffersAfterDecreasing, GetNumberRequestedOverdraftBuffers(bufferPool));
        Assert.Equal(
            numRequestedOrdinaryBuffersAfterDecreasing, GetNumberRequestedOrdinaryBuffers(bufferPool));
        Assert.Equal(numAvailableBuffersAfterDecreasing, bufferPool.NumberOfAvailableMemorySegments);
        Assert.Equal(numAvailableBuffersAfterDecreasing > 0, bufferPool.IsAvailable());

        buffers.ForEach(bufferPool.Recycle);
        bufferPool.LazyDestroy();
    }

    [Theory]
    // test increase pool size not exceed total buffers.
    [InlineData(100, 5, 6, 1, 0, false)]
    // test increase pool size to total buffers.
    [InlineData(100, 5, 7, 0, 0, false)]
    // test increase pool size exceed total buffers.
    [InlineData(100, 5, 8, 0, 1, true)]
    // test increase pool size exceed total buffers and reach maxMemorySegments.
    [InlineData(10, 8, 10, 0, 0, false)]
    public void TestIncreasePoolSize(
        int maxMemorySegments,
        int smallPoolSize,
        int largePoolSize,
        int numOverdraftBuffersAfterIncreasePoolSize,
        int numAvailableBuffersAfterIncreasePoolSize,
        bool isAvailableAfterIncreasePoolSize)
    {
        const int maxOverdraftBuffers = 2;
        var bufferPool = new LocalBufferPool(
            _networkBufferPool,
            smallPoolSize,
            maxMemorySegments,
            maxOverdraftBuffersPerGate: maxOverdraftBuffers);

        // set a small pool size.
        bufferPool.SetNumBuffers(smallPoolSize);
        Assert.Equal(smallPoolSize, bufferPool.NumBuffers);

        // request all buffer.
        var buffers = new List<MemorySegment>();
        for (int i = 0; i < smallPoolSize; i++)
        {
            buffers.Add(bufferPool.RequestMemorySegmentBlocking());
        }
        Assert.False(bufferPool.IsAvailable());

        // request all overdraft buffers.
        for (int i = 0; i < maxOverdraftBuffers; i++)
        {
            buffers.Add(bufferPool.RequestMemorySegmentBlocking());
        }
        Assert.Null(bufferPool.RequestMemorySegment());
        Assert.Equal(maxOverdraftBuffers, GetNumberRequestedOverdraftBuffers(bufferPool));
        Assert.False(bufferPool.IsAvailable());

        // set a large pool size.
        bufferPool.SetNumBuffers(largePoolSize);
        Assert.Equal(largePoolSize, bufferPool.NumBuffers);
        Assert.Equal(numAvailableBuffersAfterIncreasePoolSize, bufferPool.NumberOfAvailableMemorySegments);
        Assert.Equal(
            numOverdraftBuffersAfterIncreasePoolSize, GetNumberRequestedOverdraftBuffers(bufferPool));
        Assert.Equal(isAvailableAfterIncreasePoolSize, bufferPool.IsAvailable());

        buffers.ForEach(bufferPool.Recycle);
        bufferPool.LazyDestroy();
    }

    [Fact]
    public void TestRequestBufferOnRecycleWithOverdraft() => TestRequestBuffersOnRecycle(5);

    [Fact]
    public void TestRequestBufferOnRecycleWithoutOverdraft() => TestRequestBuffersOnRecycle(0);

    private void TestRequestBuffersOnRecycle(int maxOverdraftBuffers)
    {
        IBufferPool bufferPool1 =
            _networkBufferPool.CreateBufferPool(512, 2048, 0, int.MaxValue, maxOverdraftBuffers);
        var segments = new List<MemorySegment>();
        for (int i = 0; i < 1023; i++)
        {
            segments.Add(bufferPool1.RequestMemorySegmentBlocking());
        }
        IBufferPool bufferPool2 =
            _networkBufferPool.CreateBufferPool(512, 512, 0, int.MaxValue, maxOverdraftBuffers);
        var segments2 = new List<MemorySegment>();
        TestThread thread = TestThread.Start(() =>
        {
            for (int i = 0; i < 512; i++)
            {
                segments2.Add(bufferPool2.RequestMemorySegmentBlocking());
            }
        });

        segments.ForEach(bufferPool1.Recycle);
        bufferPool1.LazyDestroy();

        thread.Sync();
        segments2.ForEach(bufferPool2.Recycle);
        bufferPool2.LazyDestroy();
    }

    [Fact]
    public void TestRecycleExcessBuffersAfterRecycling()
    {
        _localBufferPool.SetNumBuffers(NumBuffers);

        var requests = new Queue<IBuffer>(RequestAllBuffers());
        Assert.Equal(NumBuffers, GetNumRequestedFromMemorySegmentPool());

        // Reduce the number of buffers in the local pool
        _localBufferPool.SetNumBuffers(NumBuffers / 2);

        // Need to wait until we recycle the buffers
        Assert.Equal(NumBuffers, GetNumRequestedFromMemorySegmentPool());

        for (int i = 1; i < NumBuffers / 2; i++)
        {
            requests.Dequeue().RecycleBuffer();
            Assert.Equal(NumBuffers - i, GetNumRequestedFromMemorySegmentPool());
        }

        foreach (IBuffer buffer in requests)
        {
            buffer.RecycleBuffer();
        }
    }

    [Fact]
    public void TestRecycleExcessBuffersAfterChangingNumBuffers()
    {
        _localBufferPool.SetNumBuffers(NumBuffers);

        RequestAllBuffers().ForEach(buffer => buffer.RecycleBuffer());

        Assert.Equal(NumBuffers, _localBufferPool.NumberOfAvailableMemorySegments);

        _localBufferPool.SetNumBuffers(NumBuffers / 2);

        Assert.Equal(NumBuffers / 2, _localBufferPool.NumberOfAvailableMemorySegments);
    }

    [Fact]
    public void TestSetLessThanRequiredNumBuffers()
    {
        _localBufferPool.SetNumBuffers(1);

        var exception = Assert.Throws<ArgumentException>(() => _localBufferPool.SetNumBuffers(0));
        Assert.Equal("Buffer pool needs at least 1 buffers, but tried to set to 0", exception.Message);
    }

    // ------------------------------------------------------------------------
    // Pending requests and integration with buffer futures
    // ------------------------------------------------------------------------

    [Fact]
    public void TestPendingRequestWithListenersAfterRecycle()
    {
        var notified = new List<int>();
        IBufferListener listener1 = new TestingBufferListener(buffer => Accept(1, buffer));
        IBufferListener listener2 = new TestingBufferListener(buffer => Accept(2, buffer));

        IBuffer available = Require(_localBufferPool.RequestBuffer());
        Assert.Null(_localBufferPool.RequestBuffer());

        Assert.True(_localBufferPool.AddBufferListener(listener1));
        Assert.True(_localBufferPool.AddBufferListener(listener2));

        // Recycle the buffer to notify both of the above listeners once
        available.RecycleBuffer();
        Assert.Equal([1, 2], notified);

        Assert.False(_localBufferPool.AddBufferListener(listener1));
        Assert.False(_localBufferPool.AddBufferListener(listener2));

        bool Accept(int listener, IBuffer buffer)
        {
            notified.Add(listener);
            buffer.RecycleBuffer();
            return true;
        }
    }

    [Fact]
    public void TestCancelPendingRequestsAfterDestroy()
    {
        int numDestroyed = 0;
        var listener = new TestingBufferListener(onBufferDestroyed: () => numDestroyed++);

        _localBufferPool.SetNumBuffers(1);

        IBuffer available = Require(_localBufferPool.RequestBuffer());
        Assert.Null(_localBufferPool.RequestBuffer());

        Assert.True(_localBufferPool.AddBufferListener(listener));
        _localBufferPool.LazyDestroy();

        available.RecycleBuffer();
        Assert.Equal(1, numDestroyed);
        Assert.False(_localBufferPool.AddBufferListener(listener));
    }

    /// <summary>In Java, the number of buffers of a channel becomes negative if listeners do not accept a
    /// buffer.</summary>
    [Fact]
    public void TestBuffersPerChannelWithRefusingListeners()
    {
        var bufferPool = new LocalBufferPool(_networkBufferPool, 2, 2, 1, 2);

        BufferBuilder[] builders = [bufferPool.RequestBufferBuilder(0)!, bufferPool.RequestBufferBuilder(0)!];
        Assert.Equal(2, bufferPool.GetBuffersCountUnsafe(0));

        int numRefused = 0;
        for (int i = 0; i < 3; i++)
        {
            bufferPool.AddBufferListener(new TestingBufferListener(_ => numRefused++ > 3));
        }

        builders[0].Dispose();
        Assert.Equal(3, numRefused);
        Assert.Equal(1, bufferPool.GetBuffersCountUnsafe(0));
        Assert.Equal(1, bufferPool.NumberOfAvailableMemorySegments);

        builders[1].Dispose();
        Assert.Equal(0, bufferPool.GetBuffersCountUnsafe(0));

        bufferPool.LazyDestroy();
    }

    // ------------------------------------------------------------------------
    // Concurrent requests
    // ------------------------------------------------------------------------

    [Fact]
    public void TestConcurrentRequestRecycle()
    {
        const int numConcurrentTasks = 16;
        const int numBuffersToRequestPerTask = 8 * 1024;

        _localBufferPool.SetNumBuffers(numConcurrentTasks);

        TestThread[] threads = Enumerable.Range(0, numConcurrentTasks)
            .Select(_ => TestThread.Start(() =>
            {
                for (int i = 0; i < numBuffersToRequestPerTask; i++)
                {
                    Require(_localBufferPool.RequestBuffer()).RecycleBuffer();
                }
            }))
            .ToArray();

        Array.ForEach(threads, thread => thread.Sync());
    }

    /// <summary>Several pools, of which none ever gets all the buffers that it would like to have. No buffer
    /// may be lost, and no thread may wait forever.</summary>
    [Fact]
    public void TestConcurrentBlockingRequestsOfManyPools()
    {
        const int numPools = 4;
        var globalPool = new NetworkBufferPool(10, 1);
        var pools = new IBufferPool[numPools];
        for (int i = 0; i < numPools; i++)
        {
            pools[i] = globalPool.CreateBufferPool(2, 8, 2, 3, i);
        }

        TestThread[] threads = Enumerable.Range(0, 2 * numPools)
            .Select(id => TestThread.Start(() =>
            {
                var random = new Random(id);
                IBufferPool pool = pools[id % numPools];
                for (int i = 0; i < 5000; i++)
                {
                    BufferBuilder bufferBuilder = pool.RequestBufferBuilderBlocking(random.Next(2));
                    BufferBuilder? another = pool.RequestBufferBuilder(random.Next(2));
                    if (random.Next(10) == 0)
                    {
                        Thread.Yield();
                    }
                    bufferBuilder.Dispose();
                    another?.Dispose();
                }
            }))
            .ToArray();
        Array.ForEach(threads, thread => thread.Sync());

        foreach (IBufferPool pool in pools)
        {
            Assert.Equal(0, pool.BestEffortGetNumOfUsedBuffers());
            Assert.Equal(0, pool.GetBuffersCountUnsafe(0) + pool.GetBuffersCountUnsafe(1));
        }
        globalPool.DestroyAllBufferPools();
        Assert.Equal(10, globalPool.NumberOfAvailableMemorySegments);
    }

    /// <summary>A task may be interrupted at any time. This must not keep it from returning a
    /// buffer.</summary>
    [Fact]
    public void TestRecycleWhileInterrupted()
    {
        const int numThreads = 4;
        _localBufferPool.SetNumBuffers(numThreads);

        int numInterruptions = 0;
        bool isDone = false;
        TestThread[] threads = Enumerable.Range(0, numThreads)
            .Select(_ => TestThread.Start(() =>
            {
                while (!Volatile.Read(ref isDone))
                {
                    try
                    {
                        Require(_localBufferPool.RequestBuffer()).RecycleBuffer();
                        Thread.Sleep(0);
                    }
                    catch (ThreadInterruptedException)
                    {
                        Interlocked.Increment(ref numInterruptions);
                    }
                }
            }))
            .ToArray();

        while (Volatile.Read(ref numInterruptions) < 1000 && threads.All(thread => thread.IsAlive))
        {
            Array.ForEach(threads, thread => thread.Interrupt());
            Thread.Yield();
        }
        Volatile.Write(ref isDone, true);
        Array.ForEach(threads, thread => thread.Sync());

        Assert.Equal(0, _localBufferPool.BestEffortGetNumOfUsedBuffers());
    }

    [Fact]
    public void TestBoundedBuffer()
    {
        _localBufferPool.LazyDestroy();

        _localBufferPool = new LocalBufferPool(_networkBufferPool, 1, 2);
        Assert.Equal(1, _localBufferPool.NumberOfAvailableMemorySegments);
        Assert.Equal(2, _localBufferPool.MaxNumberOfMemorySegments);

        // check min number of buffers:
        _localBufferPool.SetNumBuffers(1);
        RequestOneBuffer();

        // check max number of buffers:
        _localBufferPool.SetNumBuffers(2);
        Assert.Equal(1, _localBufferPool.NumberOfAvailableMemorySegments);
        RequestTwoBuffers();

        // try to set too large buffer size:
        _localBufferPool.SetNumBuffers(3);
        Assert.Equal(2, _localBufferPool.NumberOfAvailableMemorySegments);
        RequestTwoBuffers();

        // decrease size again
        _localBufferPool.SetNumBuffers(1);
        RequestOneBuffer();

        void RequestOneBuffer()
        {
            Assert.Equal(1, _localBufferPool.NumberOfAvailableMemorySegments);
            IBuffer buffer = Require(_localBufferPool.RequestBuffer());
            Assert.Equal(0, _localBufferPool.NumberOfAvailableMemorySegments);
            Assert.Null(_localBufferPool.RequestBuffer());
            Assert.Equal(0, _localBufferPool.NumberOfAvailableMemorySegments);
            buffer.RecycleBuffer();
            Assert.Equal(1, _localBufferPool.NumberOfAvailableMemorySegments);
        }

        void RequestTwoBuffers()
        {
            IBuffer buffer1 = Require(_localBufferPool.RequestBuffer());
            Assert.Equal(1, _localBufferPool.NumberOfAvailableMemorySegments);
            IBuffer buffer2 = Require(_localBufferPool.RequestBuffer());
            Assert.Equal(0, _localBufferPool.NumberOfAvailableMemorySegments);
            Assert.Null(_localBufferPool.RequestBuffer());
            Assert.Equal(0, _localBufferPool.NumberOfAvailableMemorySegments);
            buffer1.RecycleBuffer();
            Assert.Equal(1, _localBufferPool.NumberOfAvailableMemorySegments);
            buffer2.RecycleBuffer();
            Assert.Equal(2, _localBufferPool.NumberOfAvailableMemorySegments);
        }
    }

    /// <summary>Moves around availability of a <see cref="LocalBufferPool"/> with varying capacity.</summary>
    [Fact]
    public void TestMaxBuffersPerChannelAndAvailability()
    {
        _localBufferPool.LazyDestroy();
        _localBufferPool = new LocalBufferPool(_networkBufferPool, 1, int.MaxValue, 3, 2, 0);
        _localBufferPool.SetNumBuffers(10);
        Assert.True(_localBufferPool.GetAvailableFuture().IsCompleted);

        // request one segment from subpartition-0 and subpartition-1 respectively
        BufferBuilder bufferBuilder01 = _localBufferPool.RequestBufferBuilderBlocking(0);
        BufferBuilder bufferBuilder11 = _localBufferPool.RequestBufferBuilderBlocking(1);
        Assert.True(_localBufferPool.GetAvailableFuture().IsCompleted);

        // request one segment from subpartition-0
        BufferBuilder bufferBuilder02 = _localBufferPool.RequestBufferBuilderBlocking(0);
        Assert.False(_localBufferPool.GetAvailableFuture().IsCompleted);

        // When this channel reaches maxBuffersPerChannel, LocalBufferPool will be unavailable. But when a
        // memory segment is requested from LocalBufferPool and availableMemorySegments isn't empty,
        // maxBuffersPerChannel will be ignored and buffers will continue to be allocated.
        // Check FLINK-27522 for more information.
        BufferBuilder bufferBuilder03 = _localBufferPool.RequestBufferBuilderBlocking(0);
        BufferBuilder bufferBuilder21 = _localBufferPool.RequestBufferBuilderBlocking(2);
        BufferBuilder bufferBuilder22 = _localBufferPool.RequestBufferBuilderBlocking(2);
        Assert.False(_localBufferPool.GetAvailableFuture().IsCompleted);

        // recycle segments
        bufferBuilder11.Dispose();
        Assert.False(_localBufferPool.GetAvailableFuture().IsCompleted);
        bufferBuilder21.Dispose();
        Assert.False(_localBufferPool.GetAvailableFuture().IsCompleted);
        bufferBuilder02.Dispose();
        Assert.False(_localBufferPool.GetAvailableFuture().IsCompleted);
        bufferBuilder01.Dispose();
        Assert.True(_localBufferPool.GetAvailableFuture().IsCompleted);
        bufferBuilder03.Dispose();
        Assert.True(_localBufferPool.GetAvailableFuture().IsCompleted);
        bufferBuilder22.Dispose();
        Assert.True(_localBufferPool.GetAvailableFuture().IsCompleted);
    }

    /// <summary>Not in Java: a thread that waits for a buffer also waits until the pool is available again. A
    /// free buffer is not enough, if a subpartition has reached its limit.</summary>
    [Fact]
    public void TestBlockingRequestWaitsForTheLimitOfTheSubpartition()
    {
        var bufferPool = new LocalBufferPool(
            _networkBufferPool,
            numberOfRequiredMemorySegments: 1,
            maxNumberOfMemorySegments: 2,
            numberOfSubpartitions: 1,
            maxBuffersPerChannel: 1);
        bufferPool.SetNumBuffers(2);
        BufferBuilder first = bufferPool.RequestBufferBuilderBlocking(0);
        BufferBuilder second = bufferPool.RequestBufferBuilderBlocking(0);

        BufferBuilder? third = null;
        TestThread writer = TestThread.Start(() => third = bufferPool.RequestBufferBuilderBlocking(0));
        writer.WaitUntilWaiting();
        first.Dispose();
        Assert.Equal(1, bufferPool.NumberOfAvailableMemorySegments);
        Assert.False(bufferPool.IsAvailable());

        // the thread wakes up every second
        Thread.Sleep(TimeSpan.FromSeconds(1.5));
        Assert.True(writer.IsAlive);
        Assert.Equal(1, bufferPool.NumberOfAvailableMemorySegments);

        second.Dispose();
        writer.Sync();
        third!.Dispose();
        bufferPool.LazyDestroy();
    }

    [Fact]
    public void TestIsAvailableOrNot()
    {
        // the local buffer pool should be in available state initially
        Assert.True(_localBufferPool.IsAvailable());

        // request one buffer
        using (BufferBuilder bufferBuilder = _localBufferPool.RequestBufferBuilderBlocking())
        {
            Task availableFuture = _localBufferPool.GetAvailableFuture();
            Assert.False(availableFuture.IsCompleted);

            // set the pool size
            const int numLocalBuffers = 5;
            _localBufferPool.SetNumBuffers(numLocalBuffers);
            Assert.True(availableFuture.IsCompleted);
            Assert.True(_localBufferPool.IsAvailable());

            // drain the local buffer pool
            var buffers = new Stack<IBuffer>(NumBuffers);
            for (int i = 0; i < numLocalBuffers - 1; i++)
            {
                Assert.True(_localBufferPool.IsAvailable());
                buffers.Push(Require(_localBufferPool.RequestBuffer()));
            }
            Assert.False(_localBufferPool.IsAvailable());

            buffers.Pop().RecycleBuffer();
            Assert.True(_localBufferPool.IsAvailable());

            // recycle the requested segments to global buffer pool
            foreach (IBuffer buffer in buffers)
            {
                buffer.RecycleBuffer();
            }
            Assert.True(_localBufferPool.IsAvailable());

            // scale down (first buffer still taken), but there should still be one segment locally available
            _localBufferPool.SetNumBuffers(2);
            Assert.True(_localBufferPool.IsAvailable());

            IBuffer buffer2 = Require(_localBufferPool.RequestBuffer());
            Assert.False(_localBufferPool.IsAvailable());

            buffer2.RecycleBuffer();
            Assert.True(_localBufferPool.IsAvailable());

            // reset the pool size
            _localBufferPool.SetNumBuffers(1);
            Assert.False(_localBufferPool.GetAvailableFuture().IsCompleted);
            // recycle the requested buffer
        }

        Assert.True(_localBufferPool.IsAvailable());
        Assert.True(_localBufferPool.GetAvailableFuture().IsCompleted);
    }

    /// <summary>For FLINK-20547: https://issues.apache.org/jira/browse/FLINK-20547.</summary>
    [Fact]
    public void TestConsistentAvailability()
    {
        var globalPool = new TestNetworkBufferPool();
        var localPool = new LocalBufferPool(globalPool, 1);
        MemorySegment segment = localPool.RequestMemorySegmentBlocking();
        localPool.SetNumBuffers(2);

        localPool.Recycle(segment);
        localPool.LazyDestroy();
        globalPool.Destroy();
    }

    public static IEnumerable<object[]> OverdraftCases() =>
        from maxOverdraftBuffers in Enumerable.Range(0, 3)
        from sizes in new[] { (4, 3), (8, 5), (12, 10) }
        from channels in new[] { (2, 1), (2, 2), (3, 2) }
        select new object[] { sizes.Item1, sizes.Item2, maxOverdraftBuffers, channels.Item1, channels.Item2 };

    [Theory]
    [MemberData(nameof(OverdraftCases))]
    public void TestOverdraftBufferAndAvailability(
        int poolSize,
        int maxBuffersPerChannel,
        int maxOverdraftBuffers,
        int numberOfChannels,
        int availableChannels)
    {
        Assert.True(maxBuffersPerChannel > poolSize / numberOfChannels);
        Assert.True(numberOfChannels >= availableChannels);
        var bufferPool = new LocalBufferPool(
            _networkBufferPool,
            1,
            int.MaxValue,
            numberOfChannels,
            maxBuffersPerChannel,
            maxOverdraftBuffers);
        bufferPool.SetNumBuffers(poolSize);

        // Request all buffers inside the buffer pool
        var closeableRegistryMap = new Dictionary<int, AutoCloseableRegistry>();
        for (int i = 0; i < poolSize; i++)
        {
            int targetChannel = i % availableChannels;
            BufferBuilder? bufferBuilder = bufferPool.RequestBufferBuilder(targetChannel);
            Assert.NotNull(bufferBuilder);
            if (!closeableRegistryMap.TryGetValue(targetChannel, out AutoCloseableRegistry? registry))
            {
                registry = new AutoCloseableRegistry();
                closeableRegistryMap[targetChannel] = registry;
            }
            registry.RegisterCloseable(bufferBuilder);
            bool isAvailable = i + 1 < poolSize && i < availableChannels * (maxBuffersPerChannel - 1);
            AssertRequestedBufferAndIsAvailable(bufferPool, 0, i + 1, isAvailable);
        }

        // request overdraft buffer
        var overdraftCloseableRegistry = new AutoCloseableRegistry();
        for (int i = 0; i < maxOverdraftBuffers; i++)
        {
            BufferBuilder? bufferBuilder = bufferPool.RequestBufferBuilder(i % availableChannels);
            Assert.NotNull(bufferBuilder);
            overdraftCloseableRegistry.RegisterCloseable(bufferBuilder);
            AssertRequestedBufferAndIsAvailable(bufferPool, i + 1, poolSize + i + 1, false);
        }

        for (int i = 0; i < numberOfChannels; i++)
        {
            Assert.Null(bufferPool.RequestBufferBuilder(i));
            AssertRequestedBufferAndIsAvailable(
                bufferPool, maxOverdraftBuffers, poolSize + maxOverdraftBuffers, false);
        }

        // release all bufferBuilder
        overdraftCloseableRegistry.Dispose();
        AssertRequestedBufferAndIsAvailable(bufferPool, 0, poolSize, false);

        int numberOfRequestedBuffer = poolSize;
        foreach (AutoCloseableRegistry closeableRegistry in closeableRegistryMap.Values)
        {
            numberOfRequestedBuffer -= closeableRegistry.NumberOfRegisteredCloseables;
            closeableRegistry.Dispose();
            AssertRequestedBufferAndIsAvailable(bufferPool, 0, numberOfRequestedBuffer, true);
        }
        bufferPool.LazyDestroy();
    }

    /// <summary>The number of overdraft buffers can also be changed later.</summary>
    [Fact]
    public void TestSetMaxOverdraftBuffersPerGate()
    {
        IBuffer buffer = Require(_localBufferPool.RequestBuffer());
        Assert.Null(_localBufferPool.RequestBuffer());

        _localBufferPool.MaxOverdraftBuffersPerGate = 1;
        Assert.Equal(1, _localBufferPool.MaxOverdraftBuffersPerGate);
        IBuffer overdraftBuffer = Require(_localBufferPool.RequestBuffer());
        Assert.Null(_localBufferPool.RequestBuffer());

        buffer.RecycleBuffer();
        overdraftBuffer.RecycleBuffer();
    }

    [Fact]
    public void TestToString()
    {
        _localBufferPool.SetNumBuffers(3);
        IBuffer buffer = Require(_localBufferPool.RequestBuffer());
        Assert.Equal(
            "[size: 3, required: 1, requested: 2, available: 1, max: 2147483647, listeners: 0,"
                + "subpartitions: 0, maxBuffersPerChannel: 2147483647, destroyed: false]",
            _localBufferPool.ToString());
        buffer.RecycleBuffer();
    }

    private static void AssertRequestedBufferAndIsAvailable(
        LocalBufferPool bufferPool,
        int numberOfRequestedOverdraftBuffer,
        int numberOfRequestedBuffer,
        bool isAvailable)
    {
        Assert.Equal(numberOfRequestedOverdraftBuffer, GetNumberRequestedOverdraftBuffers(bufferPool));
        Assert.Equal(numberOfRequestedBuffer, bufferPool.BestEffortGetNumOfUsedBuffers());
        Assert.Equal(isAvailable, bufferPool.GetAvailableFuture().IsCompleted);
    }

    // ------------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------------

    private static int GetNumberRequestedOverdraftBuffers(LocalBufferPool bufferPool) =>
        Math.Max(bufferPool.NumberOfRequestedMemorySegments - bufferPool.NumBuffers, 0);

    private static int GetNumberRequestedOrdinaryBuffers(LocalBufferPool bufferPool) =>
        Math.Min(bufferPool.NumBuffers, bufferPool.NumberOfRequestedMemorySegments);

    private int GetNumRequestedFromMemorySegmentPool() =>
        _networkBufferPool.TotalNumberOfMemorySegments - _networkBufferPool.NumberOfAvailableMemorySegments;

    private List<IBuffer> RequestAllBuffers()
    {
        var requests = new List<IBuffer>(NumBuffers);
        for (int i = 0; i < NumBuffers; i++)
        {
            requests.Add(Require(_localBufferPool.RequestBuffer()));
        }
        return requests;
    }

    private static IBuffer Require(IBuffer? buffer)
    {
        Assert.NotNull(buffer);
        return buffer;
    }

    private sealed class TestNetworkBufferPool() : NetworkBufferPool(NumBuffers, MemorySegmentSize)
    {
        private int _requestCounter;

        public override MemorySegment? RequestPooledMemorySegment() =>
            _requestCounter++ == 1 ? null : base.RequestPooledMemorySegment();
    }
}
