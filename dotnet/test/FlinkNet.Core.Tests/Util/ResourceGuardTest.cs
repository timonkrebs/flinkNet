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

using FlinkNet.Tests.TestUtils;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Util;

/// <summary>Tests for the <see cref="ResourceGuard"/>.</summary>
public class ResourceGuardTest
{
    [Fact]
    public void TestClose()
    {
        var resourceGuard = new ResourceGuard();
        Assert.False(resourceGuard.IsClosed);
        resourceGuard.Dispose();
        Assert.True(resourceGuard.IsClosed);
        Assert.Throws<IOException>(resourceGuard.AcquireResource);

        // not in Java: nobody has interrupted this thread
        Thread.Sleep(0);
    }

    [Fact]
    public void TestAcquireReleaseClose()
    {
        var resourceGuard = new ResourceGuard();
        ResourceGuard.Lease lease = resourceGuard.AcquireResource();
        Assert.Equal(1, resourceGuard.LeaseCount);
        lease.Dispose();
        Assert.Equal(0, resourceGuard.LeaseCount);
        resourceGuard.Dispose();
        Assert.True(resourceGuard.IsClosed);
    }

    [Fact]
    public void TestCloseBlockIfAcquired()
    {
        var resourceGuard = new ResourceGuard();
        ResourceGuard.Lease lease = resourceGuard.AcquireResource();

        // this should block until all acquires are matched by releases.
        TestThread closerThread = TestThread.Start(resourceGuard.Dispose);
        closerThread.WaitUntilWaiting();

        // validate that the closed-status is already effective.
        Assert.True(resourceGuard.IsClosed);
        Assert.Throws<IOException>(resourceGuard.AcquireResource);

        // this matches the first acquire and will unblock the Dispose()-call in the other thread.
        lease.Dispose();
        closerThread.Sync();
    }

    [Fact]
    public void TestInterruptHandledCorrectly()
    {
        var resourceGuard = new ResourceGuard();
        ResourceGuard.Lease lease = resourceGuard.AcquireResource();
        bool isInterrupted = false;
        TestThread closerThread = TestThread.Start(() =>
        {
            resourceGuard.Dispose();
            try
            {
                Thread.Sleep(0);
            }
            catch (ThreadInterruptedException)
            {
                isInterrupted = true;
            }
        });
        closerThread.WaitUntilWaiting();

        // attempt to unblock the resource guard via interrupt.
        closerThread.Interrupt();
        Thread.Sleep(20);
        closerThread.WaitUntilWaiting();

        // proper unblocking by closing the lease.
        lease.Dispose();
        closerThread.Sync();
        Assert.True(isInterrupted);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void CloseInterruptiblyStopsWaiting()
    {
        var resourceGuard = new ResourceGuard();
        using ResourceGuard.Lease lease = resourceGuard.AcquireResource();
        TestThread closerThread = TestThread.Start(resourceGuard.CloseInterruptibly);
        closerThread.WaitUntilWaiting();

        closerThread.Interrupt();

        Assert.Throws<ThreadInterruptedException>(closerThread.Sync);
        Assert.True(resourceGuard.IsClosed);
        Assert.Equal(1, resourceGuard.LeaseCount);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void CancellationStopsWaiting()
    {
        var resourceGuard = new ResourceGuard();
        using var cancellation = new CancellationTokenSource();
        ResourceGuard.Lease lease = resourceGuard.AcquireResource();
        TestThread closerThread = TestThread.Start(
            () => resourceGuard.CloseInterruptibly(cancellation.Token));
        closerThread.WaitUntilWaiting();

        cancellation.Cancel();

        Assert.Throws<OperationCanceledException>(closerThread.Sync);
        Assert.True(resourceGuard.IsClosed);
        Assert.Equal(1, resourceGuard.LeaseCount);

        // there is nothing to wait for without a lease
        lease.Dispose();
        resourceGuard.CloseInterruptibly(cancellation.Token);
    }

    [Fact]
    public void TestLeaseCloseIsIdempotent()
    {
        var resourceGuard = new ResourceGuard();
        ResourceGuard.Lease lease1 = resourceGuard.AcquireResource();
        ResourceGuard.Lease lease2 = resourceGuard.AcquireResource();
        Assert.Equal(2, resourceGuard.LeaseCount);
        lease1.Dispose();
        Assert.Equal(1, resourceGuard.LeaseCount);
        lease1.Dispose();
        Assert.Equal(1, resourceGuard.LeaseCount);
        lease2.Dispose();
        Assert.Equal(0, resourceGuard.LeaseCount);
        ResourceGuard.Lease lease3 = resourceGuard.AcquireResource();
        Assert.Equal(1, resourceGuard.LeaseCount);
        lease2.Dispose();
        Assert.Equal(1, resourceGuard.LeaseCount);
        lease3.Dispose();
        Assert.Equal(0, resourceGuard.LeaseCount);
        resourceGuard.Dispose();
    }
}
