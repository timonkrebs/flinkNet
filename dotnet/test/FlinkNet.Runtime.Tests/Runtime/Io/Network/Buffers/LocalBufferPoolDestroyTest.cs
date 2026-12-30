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

using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Buffers;

/// <summary>Tests for the destruction of a <see cref="LocalBufferPool"/>.</summary>
public class LocalBufferPoolDestroyTest
{
    private readonly NetworkBufferPool _networkBufferPool = new(1, 4096);

    [Fact]
    public void TestRequestAfterDestroy()
    {
        var localBufferPool = new LocalBufferPool(_networkBufferPool, 1);
        localBufferPool.LazyDestroy();

        Assert.True(localBufferPool.IsDestroyed);
        Assert.True(localBufferPool.IsAvailable());
        Assert.Throws<CancelTaskException>(localBufferPool.RequestBuffer);
        Assert.Throws<CancelTaskException>(localBufferPool.RequestBufferBuilderBlocking);
    }

    /// <summary>Not in Java: who waits for a buffer must notice that the pool is destroyed.</summary>
    [Fact]
    public void TestDestroyMakesAvailable()
    {
        var localBufferPool = new LocalBufferPool(_networkBufferPool, 1);
        Assert.NotNull(localBufferPool.RequestBuffer());
        Task available = localBufferPool.GetAvailableFuture();
        Assert.False(available.IsCompleted);

        localBufferPool.LazyDestroy();

        Assert.True(available.IsCompleted);
    }

    /// <summary>
    /// Tests that a blocking request fails properly if the buffer pool is destroyed.
    ///
    /// <para>Starts a thread, which triggers an unsatisfiable blocking buffer request. After making sure that
    /// the thread is actually waiting in the blocking call, the buffer pool is destroyed and we check whether
    /// the request thread threw the expected exception.</para>
    /// </summary>
    [Fact]
    public void TestDestroyWhileBlockingRequest()
    {
        var localBufferPool = new LocalBufferPool(_networkBufferPool, 1);
        TestThread thread = StartBlockingRequest(localBufferPool);

        // Destroy the buffer pool
        localBufferPool.LazyDestroy();

        // Verify expected Exception
        var exception = Assert.Throws<CancelTaskException>(thread.Sync);
        Assert.Equal("Buffer pool has already been destroyed.", exception.Message);
    }

    /// <summary>A task that waits for a buffer can be interrupted.</summary>
    [Fact]
    public void TestInterruptBlockingRequest()
    {
        var localBufferPool = new LocalBufferPool(_networkBufferPool, 1);
        TestThread thread = StartBlockingRequest(localBufferPool);

        thread.Interrupt();

        Assert.Throws<ThreadInterruptedException>(thread.Sync);
        Assert.Equal(1, localBufferPool.BestEffortGetNumOfUsedBuffers());
        localBufferPool.LazyDestroy();
    }

    private static TestThread StartBlockingRequest(IBufferPool localBufferPool)
    {
        // Drain buffer pool
        Assert.NotNull(localBufferPool.RequestBuffer());
        Assert.Null(localBufferPool.RequestBuffer());

        TestThread thread = TestThread.Start(() => localBufferPool.RequestBufferBuilderBlocking());
        thread.WaitUntilWaiting();
        return thread;
    }
}
