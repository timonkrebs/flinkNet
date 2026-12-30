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

using System.Globalization;
using FlinkNet.Api.Common.Time;
using FlinkNet.Util.Clocks;
using Xunit;

namespace FlinkNet.Tests.Api.Common.Time;

/// <summary>Tests for <see cref="Deadline"/>.</summary>
public class DeadlineTest
{
    private readonly ManualClock _clock = new(123_456);

    [Fact]
    public void TestTimeLeft()
    {
        Deadline deadline = Deadline.FromNowWithClock(TimeSpan.FromSeconds(10), _clock);
        AssertTimeLeft(TimeSpan.FromSeconds(10), deadline);

        _clock.AdvanceTime(TimeSpan.FromSeconds(4));
        AssertTimeLeft(TimeSpan.FromSeconds(6), deadline);

        _clock.AdvanceTime(TimeSpan.FromSeconds(6));
        AssertIsOverdue(TimeSpan.Zero, deadline);

        _clock.AdvanceTime(TimeSpan.FromSeconds(1));
        AssertIsOverdue(TimeSpan.FromSeconds(-1), deadline);
    }

    /// <summary>The clock is more precise than a time span. The time left is only zero at the deadline.
    /// </summary>
    [Fact]
    public void TestFractionOfTick()
    {
        var clock = new NanosecondsClock();
        Deadline deadline = Deadline.FromNowWithClock(TimeSpan.FromTicks(1), clock);

        clock.Nanos = 1;
        AssertTimeLeft(TimeSpan.FromTicks(1), deadline);
        clock.Nanos = 99;
        AssertTimeLeft(TimeSpan.FromTicks(1), deadline);
        clock.Nanos = 100;
        AssertIsOverdue(TimeSpan.Zero, deadline);
        clock.Nanos = 101;
        AssertIsOverdue(TimeSpan.Zero, deadline);
        clock.Nanos = 200;
        AssertIsOverdue(TimeSpan.FromTicks(-1), deadline);
    }

    [Fact]
    public void TestPlus()
    {
        Deadline deadline = Deadline.FromNowWithClock(TimeSpan.Zero, _clock);
        AssertIsOverdue(TimeSpan.Zero, deadline);

        AssertTimeLeft(TimeSpan.FromSeconds(3), deadline.Plus(TimeSpan.FromSeconds(3)));
        AssertIsOverdue(TimeSpan.Zero, deadline);
    }

    /// <summary>Such a deadline never passes, instead of being in the past at once.</summary>
    [Fact]
    public void TestDurationThatIsTooLong()
    {
        Deadline deadline = Deadline.FromNowWithClock(TimeSpan.MaxValue, _clock);

        Assert.True(deadline.HasTimeLeft);
        Assert.True(deadline.TimeLeft() > TimeSpan.FromDays(290 * 365));
        Assert.True(deadline.Plus(TimeSpan.MaxValue).HasTimeLeft);
        Assert.StartsWith("23", deadline.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public void TestSystemClock()
    {
        Assert.True(Deadline.Now().IsOverdue);
        Assert.True(Deadline.FromNow(TimeSpan.FromHours(1)).HasTimeLeft);

        var inOneHour = DateTime.ParseExact(
            Deadline.FromNow(TimeSpan.FromHours(1)).ToString(),
            "yyyy-MM-dd'T'HH:mm:ss.fffffff",
            CultureInfo.InvariantCulture);
        Assert.InRange(inOneHour, DateTime.Now, DateTime.Now.AddHours(2));
    }

    private static void AssertTimeLeft(TimeSpan expected, Deadline deadline)
    {
        Assert.True(deadline.HasTimeLeft);
        Assert.False(deadline.IsOverdue);
        Assert.Equal(expected, deadline.TimeLeft());
        Assert.Equal(expected, deadline.TimeLeftIfAny());
    }

    private static void AssertIsOverdue(TimeSpan expected, Deadline deadline)
    {
        Assert.False(deadline.HasTimeLeft);
        Assert.True(deadline.IsOverdue);
        Assert.Equal(expected, deadline.TimeLeft());
        Assert.Throws<TimeoutException>(() => deadline.TimeLeftIfAny());
    }

    private sealed class NanosecondsClock : Clock
    {
        public long Nanos { get; set; }

        public override long AbsoluteTimeMillis() => RelativeTimeMillis();

        public override long RelativeTimeMillis() => Nanos / 1_000_000;

        public override long RelativeTimeNanos() => Nanos;
    }
}
