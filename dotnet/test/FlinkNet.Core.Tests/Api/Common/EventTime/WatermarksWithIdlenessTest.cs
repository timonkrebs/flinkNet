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
using FlinkNet.Api.Common.EventTime;
using FlinkNet.Util.Clocks;
using Xunit;

namespace FlinkNet.Tests.Api.Common.EventTime;

/// <summary>Tests for the <see cref="WatermarksWithIdleness{T}"/> class.</summary>
public class WatermarksWithIdlenessTest
{
    [Fact]
    public void TestZeroTimeout()
    {
        var e = Assert.Throws<ArgumentException>(
            () => new WatermarksWithIdleness<object>(
                new AscendingTimestampsWatermarks<object>(), TimeSpan.Zero, SystemClock.Instance));
        Assert.StartsWith("idleTimeout must be greater than zero", e.Message);
    }

    [Fact]
    public void TestNegativeTimeout()
    {
        Assert.Throws<ArgumentException>(
            () => new WatermarksWithIdleness<object>(
                new AscendingTimestampsWatermarks<object>(),
                TimeSpan.FromMilliseconds(-1L),
                SystemClock.Instance));
    }

    [Fact]
    public void TestInitiallyActive()
    {
        var clock = new ManualClock(Stopwatch.GetTimestamp());
        var timer = new IdlenessTimer(clock, TimeSpan.FromMilliseconds(10));

        Assert.False(timer.CheckIfIdle());
    }

    [Fact]
    public void TestIdleWithoutEvents()
    {
        var clock = new ManualClock(Stopwatch.GetTimestamp());
        var timer = new IdlenessTimer(clock, TimeSpan.FromMilliseconds(10));
        timer.CheckIfIdle(); // start timer

        clock.AdvanceTime(TimeSpan.FromMilliseconds(11));
        Assert.True(timer.CheckIfIdle());
    }

    [Fact]
    public void TestRepeatedIdleChecks()
    {
        var clock = new ManualClock(Stopwatch.GetTimestamp());
        IdlenessTimer timer = CreateTimerAndMakeIdle(clock, TimeSpan.FromMilliseconds(122));

        Assert.True(timer.CheckIfIdle());
        clock.AdvanceTime(TimeSpan.FromMilliseconds(100));
        Assert.True(timer.CheckIfIdle());
    }

    [Fact]
    public void TestActiveAfterIdleness()
    {
        var clock = new ManualClock(Stopwatch.GetTimestamp());
        IdlenessTimer timer = CreateTimerAndMakeIdle(clock, TimeSpan.FromMilliseconds(10));

        timer.Activity();
        Assert.False(timer.CheckIfIdle());
    }

    [Fact]
    public void TestIdleActiveIdle()
    {
        var clock = new ManualClock(Stopwatch.GetTimestamp());
        IdlenessTimer timer = CreateTimerAndMakeIdle(clock, TimeSpan.FromMilliseconds(122));

        // active again
        timer.Activity();
        Assert.False(timer.CheckIfIdle());

        // idle again
        timer.CheckIfIdle(); // start timer
        clock.AdvanceTime(TimeSpan.FromMilliseconds(123));
        Assert.True(timer.CheckIfIdle());
    }

    [Fact]
    public void TestIdleAfterMoreThanTheTimeout()
    {
        var clock = new ManualClock(Stopwatch.GetTimestamp());
        var timer = new IdlenessTimer(clock, TimeSpan.FromMilliseconds(10));
        timer.CheckIfIdle(); // start timer

        clock.AdvanceTime(TimeSpan.FromMilliseconds(10));
        Assert.False(timer.CheckIfIdle());
        clock.AdvanceTime(TimeSpan.FromTicks(1));
        Assert.True(timer.CheckIfIdle());
    }

    /// <summary>The nanoseconds of a timeout of more than 292 years do not fit into a <c>long</c>.</summary>
    [Fact]
    public void TestLongestTimeout()
    {
        var clock = new ManualClock(1);
        var timer = new IdlenessTimer(clock, TimeSpan.MaxValue);
        timer.CheckIfIdle(); // start timer

        clock.AdvanceTime(TimeSpan.FromDays(100_000));
        Assert.False(timer.CheckIfIdle());
    }

    /// <summary>As in Java, a time of exactly 0 means that the timer has not started.</summary>
    [Fact]
    public void TestTimeOfZero()
    {
        var clock = new ManualClock();
        var timer = new IdlenessTimer(clock, TimeSpan.FromMilliseconds(10));
        timer.CheckIfIdle();

        clock.AdvanceTime(TimeSpan.FromMilliseconds(11));
        Assert.False(timer.CheckIfIdle()); // starts the timer
        clock.AdvanceTime(TimeSpan.FromMilliseconds(11));
        Assert.True(timer.CheckIfIdle());
    }

    /// <summary>The generator marks the output as idle once, and emits watermarks again after an
    /// event.</summary>
    [Fact]
    public void TestWatermarksAndIdleness()
    {
        var output = new TestingWatermarkOutput();
        var clock = new ManualClock(1);
        var watermarks = new WatermarksWithIdleness<string>(
            new AscendingTimestampsWatermarks<string>(), TimeSpan.FromMilliseconds(10), clock);

        void EmitAfter(int milliseconds)
        {
            clock.AdvanceTime(TimeSpan.FromMilliseconds(milliseconds));
            watermarks.OnPeriodicEmit(output);
        }

        watermarks.OnEvent("a", 5, output);
        EmitAfter(100); // there was an event since the last check
        EmitAfter(100); // starts the timer
        EmitAfter(10);
        EmitAfter(1);
        EmitAfter(100);
        Assert.Equal(["4", "4", "4", "idle"], output.Calls);

        output.Calls.Clear();
        watermarks.OnEvent("b", 8, output);
        EmitAfter(100);
        EmitAfter(100);
        EmitAfter(11);
        Assert.Equal(["7", "7", "idle"], output.Calls);
    }

    /// <summary>The wrapped generator gets every event, also while the output is idle.</summary>
    [Fact]
    public void TestForwardsEvents()
    {
        var output = new TestingWatermarkOutput();
        var watermarks = new WatermarksWithIdleness<string>(
            new WatermarkPerEvent(), TimeSpan.FromMilliseconds(10), new ManualClock(1));

        watermarks.OnEvent("a", 5, output);
        watermarks.OnEvent("end", 7, output);

        Assert.Equal(["5", "7", "active"], output.Calls);
    }

    [Fact]
    public void TestNullArguments()
    {
        Assert.Throws<ArgumentNullException>(
            "watermarks",
            () => new WatermarksWithIdleness<object>(null!, TimeSpan.FromDays(1), SystemClock.Instance));
        Assert.Throws<ArgumentNullException>(
            "clock",
            () => new WatermarksWithIdleness<object>(
                new AscendingTimestampsWatermarks<object>(), TimeSpan.FromDays(1), null!));
    }

    private static IdlenessTimer CreateTimerAndMakeIdle(ManualClock clock, TimeSpan idleTimeout)
    {
        var timer = new IdlenessTimer(clock, idleTimeout);

        timer.CheckIfIdle(); // start timer
        clock.AdvanceTime(idleTimeout + TimeSpan.FromMilliseconds(1));
        Assert.True(timer.CheckIfIdle()); // trigger timer

        return timer;
    }

    private sealed class WatermarkPerEvent : IWatermarkGenerator<string>
    {
        public void OnEvent(string @event, long eventTimestamp, IWatermarkOutput output)
        {
            output.EmitWatermark(new Watermark(eventTimestamp));
            if (@event == "end")
            {
                output.MarkActive();
            }
        }

        public void OnPeriodicEmit(IWatermarkOutput output)
        {
        }
    }
}
