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
using Xunit;

namespace FlinkNet.Tests.Api.Connector.Source.Util.RateLimit;

/// <summary>Tests for the <see cref="RateLimiterStrategy"/>. Java has no test class for it.</summary>
public class RateLimiterStrategyTest
{
    [Fact]
    public async Task TestPerSecond()
    {
        IRateLimiter<ISourceSplit> rateLimiter = RateLimiterStrategy.PerSecond(40).CreateRateLimiter(4);
        long start = Environment.TickCount64;

        // the first one is granted at once, and each other one takes 100 ms
        for (int i = 0; i < 4; i++)
        {
            await rateLimiter.Acquire();
        }

        Assert.InRange(Environment.TickCount64 - start, 270, long.MaxValue);
    }

    [Fact]
    public void TestPerCheckpoint()
    {
        IRateLimiter<ISourceSplit> rateLimiter = RateLimiterStrategy.PerCheckpoint(5).CreateRateLimiter(2);

        Assert.True(rateLimiter.Acquire().IsCompletedSuccessfully);
        Assert.True(rateLimiter.Acquire().IsCompletedSuccessfully);
        Assert.False(rateLimiter.Acquire().IsCompleted);
    }

    [Fact]
    public void TestFewerRecordsPerCheckpointThanSubtasks()
    {
        IRateLimiterStrategy<ISourceSplit> strategy = RateLimiterStrategy.PerCheckpoint(2);

        var e = Assert.Throws<ArgumentException>(() => strategy.CreateRateLimiter(3));

        Assert.StartsWith("recordsPerCheckpoint has to be greater or equal to parallelism.", e.Message);
        strategy.CreateRateLimiter(2);
    }

    [Fact]
    public void TestNoOp()
    {
        IRateLimiter<ISourceSplit> rateLimiter = RateLimiterStrategy.NoOp().CreateRateLimiter(1);

        Assert.True(rateLimiter.Acquire(int.MaxValue).IsCompletedSuccessfully);
        Assert.True(rateLimiter.Acquire(int.MaxValue).IsCompletedSuccessfully);
    }

    [Fact]
    public void TestStrategyForSplitsOfCertainSource()
    {
        IRateLimiterStrategy<TestingSplit> strategy = RateLimiterStrategy.PerCheckpoint(1);

        IRateLimiter<TestingSplit> rateLimiter = strategy.CreateRateLimiter(1);

        rateLimiter.NotifyAddingSplit(new TestingSplit("a"));
        rateLimiter.NotifyCheckpointComplete(1);
        Assert.True(rateLimiter.Acquire().IsCompletedSuccessfully);
    }
}
