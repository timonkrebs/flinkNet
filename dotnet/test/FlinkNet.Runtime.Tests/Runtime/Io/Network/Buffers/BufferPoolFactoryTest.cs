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
using FlinkNet.Runtime.Io.Network.Buffers;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Buffers;

/// <summary>Tests for the creation of <see cref="LocalBufferPool"/> instances from the
/// <see cref="NetworkBufferPool"/> factory.</summary>
public sealed class BufferPoolFactoryTest : IDisposable
{
    private const int NumBuffers = 1024;

    private const int MemorySegmentSize = 128;

    private readonly NetworkBufferPool _networkBufferPool = new(NumBuffers, MemorySegmentSize);

    public void Dispose()
    {
        try
        {
            AssertAllBuffersReturned(_networkBufferPool);
        }
        finally
        {
            // in case buffers have actually been requested, we must release them again
            _networkBufferPool.DestroyAllBufferPools();
            _networkBufferPool.Destroy();
        }
    }

    private static void AssertAllBuffersReturned(NetworkBufferPool networkBufferPool) =>
        Assert.Equal(NumBuffers, networkBufferPool.NumberOfAvailableMemorySegments);

    /// <summary>Tests creating one buffer pool which requires more buffers than available.</summary>
    [Fact]
    public void TestRequireMoreThanPossible1()
    {
        var exception = Assert.Throws<IOException>(
            () => _networkBufferPool.CreateBufferPool(
                _networkBufferPool.TotalNumberOfMemorySegments + 1, int.MaxValue));
        Assert.Equal(
            "Insufficient number of network buffers: required 1025, but only 1024 available. The total "
                + "number of network buffers is currently set to 1024 of 128 bytes each. You can increase "
                + "this number by setting the configuration keys 'taskmanager.memory.network.fraction', "
                + "'taskmanager.memory.network.min', and 'taskmanager.memory.network.max'.",
            exception.Message);
    }

    /// <summary>Tests creating two buffer pools which together require more buffers than available.</summary>
    [Fact]
    public void TestRequireMoreThanPossible2()
    {
        IBufferPool bufferPool = _networkBufferPool.CreateBufferPool((NumBuffers / 2) + 1, NumBuffers);
        var exception = Assert.Throws<IOException>(
            () => _networkBufferPool.CreateBufferPool((NumBuffers / 2) + 1, NumBuffers));
        Assert.Contains(
            "Insufficient number of network buffers", exception.Message, StringComparison.Ordinal);
        bufferPool.LazyDestroy();
    }

    /// <summary>Tests creating two buffer pools which together require as many buffers as available but where
    /// there are less buffers available to the <see cref="NetworkBufferPool"/> at the time of the second
    /// <see cref="LocalBufferPool"/> creation.</summary>
    [Fact]
    public void TestOverprovisioned()
    {
        // note: this is also the minimum number of buffers reserved for pool2
        const int buffersToTakeFromPool1 = (NumBuffers / 2) + 1;
        // note: this is also the minimum number of buffers reserved for pool1
        const int buffersToTakeFromPool2 = NumBuffers - buffersToTakeFromPool1;

        var buffers = new Queue<IBuffer>(NumBuffers);
        IBufferPool bufferPool1 = _networkBufferPool.CreateBufferPool(buffersToTakeFromPool2, NumBuffers);

        // take more buffers than the minimum required
        for (int i = 0; i < buffersToTakeFromPool1; ++i)
        {
            buffers.Enqueue(Require(bufferPool1.RequestBuffer()));
        }
        Assert.Equal(buffersToTakeFromPool1, bufferPool1.BestEffortGetNumOfUsedBuffers());
        Assert.Equal(NumBuffers, bufferPool1.NumBuffers);

        // create a second pool which requires more buffers than are available at the moment
        IBufferPool bufferPool2 = _networkBufferPool.CreateBufferPool(buffersToTakeFromPool1, NumBuffers);

        Assert.Equal(bufferPool2.NumberOfRequiredMemorySegments, bufferPool2.NumBuffers);
        Assert.Equal(bufferPool1.NumberOfRequiredMemorySegments, bufferPool1.NumBuffers);
        Assert.Null(bufferPool1.RequestBuffer());

        // take all remaining buffers
        for (int i = 0; i < buffersToTakeFromPool2; ++i)
        {
            buffers.Enqueue(Require(bufferPool2.RequestBuffer()));
        }
        Assert.Equal(buffersToTakeFromPool2, bufferPool2.BestEffortGetNumOfUsedBuffers());

        // we should be able to get one more but this is currently given out to bufferPool1 and taken by
        // buffer1
        Assert.Null(bufferPool2.RequestBuffer());

        // as soon as one excess buffer of bufferPool1 is recycled, it should be available for bufferPool2
        buffers.Dequeue().RecycleBuffer();
        // recycle returns the excess buffer to the network buffer pool from where it's eagerly fetched by
        // pool 2
        Assert.Equal(0, _networkBufferPool.NumberOfAvailableMemorySegments);
        // verify the number of buffers taken from the pools
        Assert.Equal(
            buffersToTakeFromPool1 - 1,
            bufferPool1.BestEffortGetNumOfUsedBuffers() + bufferPool1.NumberOfAvailableMemorySegments);
        Assert.Equal(
            buffersToTakeFromPool2 + 1,
            bufferPool2.BestEffortGetNumOfUsedBuffers() + bufferPool2.NumberOfAvailableMemorySegments);

        foreach (IBuffer buffer in buffers)
        {
            buffer.RecycleBuffer();
        }
        bufferPool1.LazyDestroy();
        bufferPool2.LazyDestroy();
    }

    [Fact]
    public void TestBoundedPools()
    {
        IBufferPool bufferPool1 = _networkBufferPool.CreateBufferPool(1, 1);
        Assert.Equal(1, bufferPool1.NumBuffers);

        IBufferPool bufferPool2 = _networkBufferPool.CreateBufferPool(1, 2);
        Assert.Equal(2, bufferPool2.NumBuffers);

        Destroy(bufferPool1, bufferPool2);
    }

    [Fact]
    public void TestSingleManagedPoolGetsAll()
    {
        IBufferPool bufferPool = _networkBufferPool.CreateBufferPool(1, int.MaxValue);
        Assert.Equal(NumBuffers, bufferPool.NumBuffers);
        bufferPool.LazyDestroy();
    }

    [Fact]
    public void TestSingleManagedPoolGetsAllExceptFixedOnes()
    {
        IBufferPool fixedBufferPool = _networkBufferPool.CreateBufferPool(24, 24);
        IBufferPool flexibleBufferPool = _networkBufferPool.CreateBufferPool(1, int.MaxValue);

        Assert.Equal(24, fixedBufferPool.NumBuffers);
        Assert.Equal(NumBuffers - 24, flexibleBufferPool.NumBuffers);

        Destroy(fixedBufferPool, flexibleBufferPool);
    }

    [Fact]
    public void TestUniformDistribution() => TestUniformDistributionWith(1, int.MaxValue);

    /// <summary>Tests that buffers, once given to an initial buffer pool, get re-distributed to a second one
    /// in case both buffer pools request half of the available buffer count.</summary>
    [Fact]
    public void TestUniformDistributionAllBuffers() =>
        TestUniformDistributionWith(NumBuffers / 2, int.MaxValue);

    [Fact]
    public void TestUniformDistributionBounded1() => TestUniformDistributionWith(1, NumBuffers);

    private void TestUniformDistributionWith(int numRequiredBuffers, int maxUsedBuffers)
    {
        IBufferPool first = _networkBufferPool.CreateBufferPool(numRequiredBuffers, maxUsedBuffers);
        Assert.Equal(NumBuffers, first.NumBuffers);

        IBufferPool second = _networkBufferPool.CreateBufferPool(numRequiredBuffers, maxUsedBuffers);
        Assert.Equal(NumBuffers / 2, first.NumBuffers);
        Assert.Equal(NumBuffers / 2, second.NumBuffers);

        Destroy(first, second);
    }

    [Fact]
    public void TestUniformDistributionBounded2()
    {
        IBufferPool first = _networkBufferPool.CreateBufferPool(1, 10);
        Assert.Equal(10, first.NumBuffers);

        IBufferPool second = _networkBufferPool.CreateBufferPool(1, 10);
        Assert.Equal(10, first.NumBuffers);
        Assert.Equal(10, second.NumBuffers);

        Destroy(first, second);
    }

    [Fact]
    public void TestUniformDistributionBounded3()
    {
        var globalPool = new NetworkBufferPool(3, 128);
        IBufferPool first = globalPool.CreateBufferPool(1, 10);
        Assert.Equal(3, first.NumBuffers);

        IBufferPool second = globalPool.CreateBufferPool(1, 10);
        // the order of which buffer pool received 2 or 1 buffer is undefined
        Assert.Equal(3, first.NumBuffers + second.NumBuffers);
        Assert.NotEqual(3, first.NumBuffers);
        Assert.NotEqual(3, second.NumBuffers);

        IBufferPool third = globalPool.CreateBufferPool(1, 10);
        Assert.Equal(1, first.NumBuffers);
        Assert.Equal(1, second.NumBuffers);
        Assert.Equal(1, third.NumBuffers);

        // Wrong number of available segments after creating buffer pools.
        Assert.Equal(0, globalPool.NumberOfAvailableMemorySegments);

        globalPool.DestroyAllBufferPools();
        globalPool.Destroy();
    }

    /// <summary>Tests the interaction of requesting memory segments and creating local buffer pool and
    /// verifies the number of assigned buffers match after redistributing buffers because of newly requested
    /// memory segments or new buffer pools created.</summary>
    [Fact]
    public void TestUniformDistributionBounded4()
    {
        var globalPool = new NetworkBufferPool(10, 128);
        IBufferPool first = globalPool.CreateBufferPool(1, 10);
        Assert.Equal(10, first.NumBuffers);

        IReadOnlyCollection<MemorySegment> segmentList1 = globalPool.RequestUnpooledMemorySegments(2);
        Assert.Equal(2, segmentList1.Count);
        Assert.Equal(8, first.NumBuffers);

        IBufferPool second = globalPool.CreateBufferPool(1, 10);
        AssertSizes(4);

        IReadOnlyCollection<MemorySegment> segmentList2 = globalPool.RequestUnpooledMemorySegments(2);
        Assert.Equal(2, segmentList2.Count);
        AssertSizes(3);

        IReadOnlyCollection<MemorySegment> segmentList3 = globalPool.RequestUnpooledMemorySegments(2);
        Assert.Equal(2, segmentList3.Count);
        AssertSizes(2);

        Assert.Equal(2, globalPool.NumberOfAvailableMemorySegments);

        globalPool.RecycleUnpooledMemorySegments(segmentList1);
        Assert.Equal(4, globalPool.NumberOfAvailableMemorySegments);
        AssertSizes(3);

        globalPool.RecycleUnpooledMemorySegments(segmentList2);
        Assert.Equal(6, globalPool.NumberOfAvailableMemorySegments);
        AssertSizes(4);

        globalPool.RecycleUnpooledMemorySegments(segmentList3);
        Assert.Equal(8, globalPool.NumberOfAvailableMemorySegments);
        AssertSizes(5);

        first.LazyDestroy();
        Assert.Equal(9, globalPool.NumberOfAvailableMemorySegments);
        Assert.Equal(10, second.NumBuffers);

        globalPool.DestroyAllBufferPools();
        globalPool.Destroy();

        void AssertSizes(int expected)
        {
            Assert.Equal(expected, first.NumBuffers);
            Assert.Equal(expected, second.NumBuffers);
        }
    }

    [Fact]
    public void TestBufferRedistributionMixed1()
    {
        // try multiple times for various orders during redistribution
        for (int i = 0; i < 100; ++i)
        {
            var networkBufferPool = new NetworkBufferPool(NumBuffers, 1);
            IBufferPool first = networkBufferPool.CreateBufferPool(1, 10);
            Assert.Equal(10, first.NumBuffers);

            IBufferPool second = networkBufferPool.CreateBufferPool(1, 10);
            Assert.Equal(10, first.NumBuffers);
            Assert.Equal(10, second.NumBuffers);

            IBufferPool third = networkBufferPool.CreateBufferPool(1, int.MaxValue);
            // note: exact buffer distribution depends on the order during the redistribution
            AssertSizes(1, first, second, third);

            IBufferPool fourth = networkBufferPool.CreateBufferPool(1, int.MaxValue);
            // note: exact buffer distribution depends on the order during the redistribution
            AssertSizes(2, first, second, third, fourth);

            Destroy(first, second, third, fourth);
            AssertAllBuffersReturned(networkBufferPool);
        }

        static void AssertSizes(int unboundedPools, params IBufferPool[] pools)
        {
            int avail = NumBuffers - pools.Length;
            foreach (IBufferPool pool in pools)
            {
                int size =
                    (avail * Math.Min(avail, pool.MaxNumberOfMemorySegments - 1)
                        / ((unboundedPools * avail) + 20 - 2))
                    + 1;
                Assert.InRange(pool.NumBuffers, size, size + 1);
            }
        }
    }

    [Fact]
    public void TestAllDistributed()
    {
        var random = new Random();
        // try multiple times for various orders during redistribution
        for (int i = 0; i < 100; ++i)
        {
            var networkBufferPool = new NetworkBufferPool(NumBuffers, 1);

            var pools = new List<IBufferPool>();
            const int numPools = NumBuffers / 32;
            long maxTotalUsed = 0;
            for (int j = 0; j < numPools; j++)
            {
                int numRequiredBuffers = random.Next(7) + 1;
                // make unbounded buffers more likely:
                int maxUsedBuffers =
                    random.Next(2) == 0 ? int.MaxValue : Math.Max(1, random.Next(10) + numRequiredBuffers);
                pools.Add(networkBufferPool.CreateBufferPool(numRequiredBuffers, maxUsedBuffers));
                maxTotalUsed = Math.Min(NumBuffers, maxTotalUsed + maxUsedBuffers);

                // after every iteration, all buffers (up to maxTotalUsed) must be distributed
                Assert.Equal(maxTotalUsed, pools.Sum(pool => pool.NumBuffers));
            }

            Destroy(pools.ToArray());
            AssertAllBuffersReturned(networkBufferPool);
        }
    }

    [Fact]
    public void TestCreateDestroy()
    {
        IBufferPool first = _networkBufferPool.CreateBufferPool(1, int.MaxValue);
        Assert.Equal(NumBuffers, first.NumBuffers);

        IBufferPool second = _networkBufferPool.CreateBufferPool(1, int.MaxValue);
        Assert.Equal(NumBuffers / 2, first.NumBuffers);
        Assert.Equal(NumBuffers / 2, second.NumBuffers);

        first.LazyDestroy();
        Assert.Equal(NumBuffers, second.NumBuffers);

        second.LazyDestroy();
    }

    /// <summary>A pool that could not be created must not reserve any buffers.</summary>
    [Fact]
    public void TestInvalidArguments()
    {
        (int Required, int Max, int Subpartitions, int MaxPerChannel, int Overdraft, string Message)[] cases =
        [
            (0, 10, 0, int.MaxValue, 0,
                "Required number of memory segments (0) should be larger than 0."),
            (10, 9, 0, int.MaxValue, 0,
                "Maximum number of memory segments (9) should not be smaller than minimum (10)."),
            (10, 10, 1, 0, 0,
                "Maximum number of buffers for each channel (0) should be larger than 0."),
            (10, 10, 1, 1, -1,
                "Maximum number of overdraft buffers for each gate (-1) should not be less than 0."),
        ];
        foreach (var (required, max, subpartitions, maxPerChannel, overdraft, message) in cases)
        {
            var exception = Assert.Throws<ArgumentException>(
                () => _networkBufferPool.CreateBufferPool(
                    required, max, subpartitions, maxPerChannel, overdraft));
            Assert.Equal(message, exception.Message);
        }

        _networkBufferPool.CreateBufferPool(NumBuffers, NumBuffers).LazyDestroy();

        Assert.Throws<ArgumentException>(() => _networkBufferPool.DestroyBufferPool(new NoOpBufferPool()));
    }

    private static void Destroy(params IBufferPool[] pools)
    {
        foreach (IBufferPool pool in pools)
        {
            pool.LazyDestroy();
        }
    }

    private static IBuffer Require(IBuffer? buffer)
    {
        Assert.NotNull(buffer);
        return buffer;
    }
}
