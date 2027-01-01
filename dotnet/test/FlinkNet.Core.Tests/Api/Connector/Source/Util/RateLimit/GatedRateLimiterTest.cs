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

using FlinkNet.Api.Connector.Source;
using FlinkNet.Api.Connector.Source.Util.RateLimit;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Api.Connector.Source.Util.RateLimit;

/// <summary>Tests for the <see cref="GatedRateLimiter"/>.</summary>
public class GatedRateLimiterTest
{
    [Fact]
    public void TestCapacityNotExceededOnCheckpoint()
    {
        const int capacityPerCycle = 5;

        IRateLimiter<ISourceSplit> gatedRateLimiter = new GatedRateLimiter(capacityPerCycle);
        for (int x = 0; x < capacityPerCycle; x++)
        {
            Assert.True(gatedRateLimiter.Acquire().IsCompletedSuccessfully);
        }

        Task postInitialBatch = gatedRateLimiter.Acquire();
        Assert.False(postInitialBatch.IsCompleted);

        gatedRateLimiter.NotifyCheckpointComplete(0);
        Assert.True(postInitialBatch.IsCompletedSuccessfully);

        for (int x = 0; x < capacityPerCycle - 1; x++)
        {
            Assert.True(gatedRateLimiter.Acquire().IsCompletedSuccessfully);
        }

        Task postCheckpoint = gatedRateLimiter.Acquire();
        Assert.False(postCheckpoint.IsCompleted);
    }

    // ------------------------------------------------------------------------
    //  not in Java
    // ------------------------------------------------------------------------

    [Fact]
    public void TestCheckpointBeforeFirstRequest()
    {
        var rateLimiter = new GatedRateLimiter(1);

        rateLimiter.NotifyCheckpointComplete(0);

        Assert.True(rateLimiter.Acquire(1).IsCompletedSuccessfully);
        Assert.False(rateLimiter.Acquire(1).IsCompleted);
    }

    [Fact]
    public void TestInterruptionDoesNotReachThreadThatCompletesRequest()
    {
        var rateLimiter = new GatedRateLimiter(1);
        rateLimiter.Acquire(1);
        Task request = rateLimiter.Acquire(1);

        TestInterruption.WhileItWaitsForContinuations(request, () => rateLimiter.NotifyCheckpointComplete(0));

        Assert.True(request.IsCompletedSuccessfully);
    }

    [Fact]
    public void TestCheckpointWithoutWaitingRequest()
    {
        var rateLimiter = new GatedRateLimiter(2);
        rateLimiter.Acquire(1);

        // the capacity that has not been used is lost
        rateLimiter.NotifyCheckpointComplete(0);

        Assert.True(rateLimiter.Acquire(1).IsCompletedSuccessfully);
        Assert.True(rateLimiter.Acquire(1).IsCompletedSuccessfully);
        Assert.False(rateLimiter.Acquire(1).IsCompleted);
    }

    [Fact]
    public void TestSeveralCheckpointsAfterWaitingRequest()
    {
        var rateLimiter = new GatedRateLimiter(1);
        rateLimiter.Acquire(1);
        Task waiting = rateLimiter.Acquire(1);

        rateLimiter.NotifyCheckpointComplete(0);
        rateLimiter.NotifyCheckpointComplete(1);

        Assert.True(waiting.IsCompletedSuccessfully);
        Assert.True(rateLimiter.Acquire(1).IsCompletedSuccessfully);
        Assert.False(rateLimiter.Acquire(1).IsCompleted);
    }

    [Fact]
    public void TestRequestForSeveralEvents()
    {
        var rateLimiter = new GatedRateLimiter(3);
        Assert.True(rateLimiter.Acquire(2).IsCompletedSuccessfully);
        Assert.True(rateLimiter.Acquire(2).IsCompletedSuccessfully);

        Task waiting = rateLimiter.Acquire(2);
        Assert.False(waiting.IsCompleted);

        // the waiting request uses capacity of the new cycle
        rateLimiter.NotifyCheckpointComplete(0);
        Assert.True(waiting.IsCompletedSuccessfully);
        Assert.True(rateLimiter.Acquire(1).IsCompletedSuccessfully);
        Assert.False(rateLimiter.Acquire(1).IsCompleted);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void TestInvalidCapacity(int capacityPerCycle) =>
        Assert.Throws<ArgumentException>(() => new GatedRateLimiter(capacityPerCycle));
}
