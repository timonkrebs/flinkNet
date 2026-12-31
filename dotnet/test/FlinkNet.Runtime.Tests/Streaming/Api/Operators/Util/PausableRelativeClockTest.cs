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

using FlinkNet.Streaming.Api.Operators.Util;
using FlinkNet.Util.Clocks;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators.Util;

public class PausableRelativeClockTest
{
    private const long TimeStep = 14;

    private readonly ManualClock _baseClock = new();

    private readonly PausableRelativeClock _relativeClock;

    public PausableRelativeClockTest()
    {
        _relativeClock = new PausableRelativeClock(_baseClock);
    }

    [Fact]
    public void SimpleTest()
    {
        long startMillis = _relativeClock.RelativeTimeMillis();
        long startNanos = _relativeClock.RelativeTimeNanos();

        AdvanceTime();

        long endNanos = _relativeClock.RelativeTimeNanos();
        long endMillis = _relativeClock.RelativeTimeMillis();

        Assert.Equal(TimeStep, (endNanos - startNanos) / 1_000_000);
        Assert.Equal(TimeStep, endMillis - startMillis);
    }

    [Fact]
    public void PausedTest()
    {
        long startMillis = _relativeClock.RelativeTimeMillis();
        long startNanos = _relativeClock.RelativeTimeNanos();

        AdvanceTime();

        _relativeClock.Pause();
        AdvanceTime(); // doesn't count
        _relativeClock.Pause();
        AdvanceTime(); // doesn't count
        _relativeClock.UnPause();
        AdvanceTime(); // doesn't count
        _relativeClock.UnPause();

        AdvanceTime();

        _relativeClock.Pause();
        AdvanceTime(); // doesn't count

        // leave the clock blocked
        long endNanos = _relativeClock.RelativeTimeNanos();
        long endMillis = _relativeClock.RelativeTimeMillis();

        Assert.Equal(TimeStep * 2, (endNanos - startNanos) / 1_000_000);
        Assert.Equal(TimeStep * 2, endMillis - startMillis);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestOnlyAPausedClockCanContinue()
    {
        Assert.Throws<InvalidOperationException>(_relativeClock.UnPause);

        _relativeClock.Pause();
        _relativeClock.UnPause();

        Assert.Throws<InvalidOperationException>(_relativeClock.UnPause);
    }

    private void AdvanceTime() => _baseClock.AdvanceTime(TimeSpan.FromMilliseconds(TimeStep));
}
