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

using System.Diagnostics;
using FlinkNet.Util.Clocks;
using Xunit;

namespace FlinkNet.Tests.Util.Clocks;

/// <summary>Tests for <see cref="SystemClock"/> and <see cref="ManualClock"/>.</summary>
public class ClockTest
{
    [Fact]
    public void TestSystemClock()
    {
        SystemClock clock = SystemClock.Instance;

        long now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        Assert.InRange(clock.AbsoluteTimeMillis(), now, now + 60_000);

        double before = ToSeconds(Stopwatch.GetTimestamp());
        long nanos = clock.RelativeTimeNanos();
        long millis = clock.RelativeTimeMillis();
        double after = ToSeconds(Stopwatch.GetTimestamp());
        Assert.InRange(nanos / 1e9, before - 1e-3, after + 1e-3);
        Assert.InRange(millis / 1e3, before - 2e-3, after + 1e-3);
        Assert.InRange(clock.RelativeTimeNanos(), nanos, long.MaxValue);
    }

    [Fact]
    public void TestManualClock()
    {
        var clock = new ManualClock(2_500_000);
        Assert.Equal(2_500_000, clock.RelativeTimeNanos());
        Assert.Equal(2, clock.RelativeTimeMillis());
        Assert.Equal(2, clock.AbsoluteTimeMillis());

        clock.AdvanceTime(TimeSpan.FromSeconds(1));
        clock.AdvanceTime(TimeSpan.FromTicks(1));
        Assert.Equal(1_002_500_100, clock.RelativeTimeNanos());
        Assert.Equal(1002, clock.RelativeTimeMillis());

        // time can also move backwards
        clock.AdvanceTime(TimeSpan.FromSeconds(-2));
        Assert.Equal(-997_499_900, clock.RelativeTimeNanos());
        Assert.Equal(-997, clock.RelativeTimeMillis());

        Assert.Equal(0, new ManualClock().RelativeTimeNanos());
    }

    [Fact]
    public void TestManualClockOverflow()
    {
        var clock = new ManualClock(5);

        Assert.Throws<OverflowException>(() => clock.AdvanceTime(TimeSpan.MaxValue));
        Assert.Equal(5, clock.RelativeTimeNanos());
    }

    private static double ToSeconds(long timestamp) => timestamp / (double)Stopwatch.Frequency;
}
