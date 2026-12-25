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

using FlinkNet.Api.Connector.Source.Util.RateLimit;
using Xunit;

namespace FlinkNet.Tests.Api.Connector.Source.Util.RateLimit;

/// <summary>Tests for the <see cref="PerSecondRateLimiter"/>. Java uses Guava's rate limiter
/// instead.</summary>
public class PerSecondRateLimiterTest
{
    private readonly ManualTimeProvider _time = new();

    [Fact]
    public void TestConstantRate()
    {
        var rateLimiter = new PerSecondRateLimiter(4, _time);
        Assert.True(rateLimiter.Acquire(1).IsCompletedSuccessfully);

        for (int i = 0; i < 10; i++)
        {
            Assert.Equal(250, MillisUntilGranted(rateLimiter.Acquire(1)));
        }
    }

    [Fact]
    public void TestRequestIsNotGrantedTooEarly()
    {
        var rateLimiter = new PerSecondRateLimiter(3, _time);
        rateLimiter.Acquire(1);

        Assert.Equal(334, MillisUntilGranted(rateLimiter.Acquire(1)));
        Assert.Equal(333, MillisUntilGranted(rateLimiter.Acquire(1)));
        Assert.Equal(333, MillisUntilGranted(rateLimiter.Acquire(1)));
    }

    [Fact]
    public void TestRequestForManyEventsDelaysNextRequest()
    {
        var rateLimiter = new PerSecondRateLimiter(4, _time);

        Assert.True(rateLimiter.Acquire(20).IsCompletedSuccessfully);
        Assert.Equal(5000, MillisUntilGranted(rateLimiter.Acquire(1)));
        Assert.Equal(250, MillisUntilGranted(rateLimiter.Acquire(1)));
    }

    [Fact]
    public void TestUnusedEventsAreAvailableLater()
    {
        var rateLimiter = new PerSecondRateLimiter(4, _time);
        rateLimiter.Acquire(1);

        // two events have been possible in the meantime, and another one is possible now
        _time.Advance(TimeSpan.FromMilliseconds(750));

        Assert.True(rateLimiter.Acquire(1).IsCompletedSuccessfully);
        Assert.True(rateLimiter.Acquire(1).IsCompletedSuccessfully);
        Assert.True(rateLimiter.Acquire(1).IsCompletedSuccessfully);
        Assert.Equal(250, MillisUntilGranted(rateLimiter.Acquire(1)));
    }

    [Fact]
    public void TestUnusedEventsOfAtMostOneSecondAreAvailableLater()
    {
        var rateLimiter = new PerSecondRateLimiter(4, _time);

        _time.Advance(TimeSpan.FromHours(1));

        for (int i = 0; i < 5; i++)
        {
            Assert.True(rateLimiter.Acquire(1).IsCompletedSuccessfully);
        }
        Assert.Equal(250, MillisUntilGranted(rateLimiter.Acquire(1)));
    }

    [Fact]
    public void TestLateRequestIsCompensated()
    {
        var rateLimiter = new PerSecondRateLimiter(4, _time);
        rateLimiter.Acquire(1);
        _time.Advance(TimeSpan.FromMilliseconds(100));

        Assert.Equal(150, MillisUntilGranted(rateLimiter.Acquire(1)));
    }

    [Fact]
    public void TestRateAboveTimerResolution()
    {
        var rateLimiter = new PerSecondRateLimiter(10_000, _time);

        int numEvents = 0;
        long millis = 0;
        while (millis < 1000)
        {
            millis += MillisUntilGranted(rateLimiter.Acquire(1));
            numEvents++;
        }

        // a delay takes at least one millisecond, so 10 events are possible at once after it
        Assert.InRange(numEvents, 9_990, 10_010);
    }

    [Theory]
    [InlineData(double.PositiveInfinity)]
    [InlineData(double.MaxValue)]
    public void TestUnlimitedRate(double maxPerSecond)
    {
        var rateLimiter = new PerSecondRateLimiter(maxPerSecond, _time);

        for (int i = 0; i < 10; i++)
        {
            Assert.True(rateLimiter.Acquire(int.MaxValue).IsCompletedSuccessfully);
            _time.Advance(TimeSpan.FromMilliseconds(i % 2));
        }
    }

    [Fact]
    public void TestVeryLowRate()
    {
        var rateLimiter = new PerSecondRateLimiter(1 / TimeSpan.FromDays(100).TotalSeconds, _time);
        Assert.True(rateLimiter.Acquire(1).IsCompletedSuccessfully);

        Task next = rateLimiter.Acquire(1);
        for (int day = 0; day < 100; day++)
        {
            Assert.False(next.IsCompleted);
            _time.Advance(TimeSpan.FromDays(1));
        }

        Assert.True(next.IsCompletedSuccessfully);
    }

    [Fact]
    public void TestLowestRate()
    {
        var rateLimiter = new PerSecondRateLimiter(double.Epsilon, _time);
        _time.Advance(TimeSpan.FromSeconds(1));
        Assert.True(rateLimiter.Acquire(int.MaxValue).IsCompletedSuccessfully);

        Task next = rateLimiter.Acquire(int.MaxValue);
        _time.Advance(TimeSpan.FromDays(100_000));

        Assert.False(next.IsCompleted);
    }

    [Fact]
    public async Task TestWithSystemTime()
    {
        var rateLimiter = new PerSecondRateLimiter(100);
        long start = Environment.TickCount64;

        for (int i = 0; i < 11; i++)
        {
            await rateLimiter.Acquire(1);
        }

        Assert.InRange(Environment.TickCount64 - start, 80, long.MaxValue);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(double.NaN)]
    public void TestInvalidRate(double maxPerSecond) =>
        Assert.Throws<ArgumentException>(() => new PerSecondRateLimiter(maxPerSecond));

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public Task TestInvalidNumberOfEvents(int numberOfEvents) =>
        Assert.ThrowsAsync<ArgumentException>(() => new PerSecondRateLimiter(1).Acquire(numberOfEvents));

    private long MillisUntilGranted(Task request)
    {
        long millis = 0;
        while (!request.IsCompleted)
        {
            _time.Advance(TimeSpan.FromMilliseconds(1));
            millis++;
        }
        Assert.True(request.IsCompletedSuccessfully);
        return millis;
    }
}
