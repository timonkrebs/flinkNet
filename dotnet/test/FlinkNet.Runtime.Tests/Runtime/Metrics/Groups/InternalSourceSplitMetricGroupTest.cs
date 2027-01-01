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

using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Tests.TestUtils.Logging;
using FlinkNet.Util.Clocks;
using Microsoft.Extensions.Logging;
using Xunit;

namespace FlinkNet.Tests.Runtime.Metrics.Groups;

/// <summary>Tests for the <see cref="InternalSourceSplitMetricGroup"/>.</summary>
public class InternalSourceSplitMetricGroupTest
{
    private readonly ManualClock _clock = new(1_000_000_000_000);

    private readonly InternalSourceSplitMetricGroup _metricGroup;

    public InternalSourceSplitMetricGroupTest() =>
        _metricGroup = InternalSourceSplitMetricGroup.Wrap(
            UnregisteredMetricGroups.CreateUnregisteredOperatorMetricGroup(), _clock, "splitId", () => 7);

    private void Advance(long milliseconds) => _clock.AdvanceTime(TimeSpan.FromMilliseconds(milliseconds));

    [Fact]
    public void TestClocksStartTickingAfterSplitStarted()
    {
        Advance(4);
        // assert clocks aren't ticking before the split has started:
        AssertTimes(0, 0, 0);
        Assert.Equal(0, _metricGroup.ActiveTimePerSecond);

        _metricGroup.MarkSplitStart();
        Advance(6);
        AssertTimes(0, 0, 6);
        Assert.Equal(1000, _metricGroup.ActiveTimePerSecond);
    }

    [Fact]
    public void TestConsistencyOfTime()
    {
        const long pausedTime = 2;
        const long activeTime = 4;
        const long idleTime = 1000 - pausedTime - activeTime;
        _metricGroup.MarkSplitStart();
        _metricGroup.MarkPaused();
        Advance(pausedTime);
        _metricGroup.MarkNotPaused();
        Advance(activeTime);
        _metricGroup.MarkIdle();
        Advance(idleTime);
        _metricGroup.MarkNotIdle();

        AssertTimes(pausedTime, idleTime, activeTime);
    }

    /// <summary>Not in Java: a split is never paused and idle at the same time.</summary>
    [Fact]
    public void TestStates()
    {
        Assert.Equal(7, _metricGroup.CurrentWatermark);
        AssertState(isPaused: false, isIdle: false);
        _metricGroup.MarkPaused();
        AssertState(isPaused: true, isIdle: false);
        _metricGroup.MarkIdle();
        AssertState(isPaused: false, isIdle: true);
        _metricGroup.MarkPaused();
        AssertState(isPaused: true, isIdle: false);
        _metricGroup.MarkNotPaused();
        AssertState(isPaused: false, isIdle: false);
        _metricGroup.MarkIdle();
        _metricGroup.MarkNotIdle();
        AssertState(isPaused: false, isIdle: false);
    }

    /// <summary>Not in Java: the first change of the state starts the split if nobody has done it.</summary>
    [Theory]
    [InlineData("paused", 3, 0, 0)]
    [InlineData("idle", 0, 3, 0)]
    [InlineData("not paused", 0, 0, 3)]
    [InlineData("not idle", 0, 0, 3)]
    public void TestFirstChangeStartsSplit(string state, long pausedTime, long idleTime, double activeTime)
    {
        Advance(4);
        switch (state)
        {
            case "paused":
                _metricGroup.MarkPaused();
                break;
            case "idle":
                _metricGroup.MarkIdle();
                break;
            case "not paused":
                _metricGroup.MarkNotPaused();
                break;
            default:
                _metricGroup.MarkNotIdle();
                break;
        }
        Advance(3);
        _metricGroup.UpdateTimers();
        AssertTimes(pausedTime, idleTime, activeTime);

        // The split isn't started again.
        _metricGroup.MarkNotPaused();
        _metricGroup.MarkNotIdle();
        Advance(5);
        AssertTimes(pausedTime, idleTime, activeTime + 5);
    }

    /// <summary>Not in Java: the time in which a split was neither paused nor idle, per second.</summary>
    [Fact]
    public void TestActiveTimePerSecond()
    {
        _metricGroup.MarkSplitStart();
        _metricGroup.MarkPaused();
        Advance(1000);
        _metricGroup.MarkNotPaused();
        _metricGroup.MarkIdle();
        Advance(1500);
        _metricGroup.MarkNotIdle();
        Advance(2500);
        _metricGroup.UpdateTimers(); // is called every five seconds

        Assert.Equal(200, _metricGroup.PausedTimePerSecond);
        Assert.Equal(300, _metricGroup.IdleTimePerSecond);
        Assert.Equal(500, _metricGroup.ActiveTimePerSecond);
    }

    /// <summary>Not in Java: only a direct change between paused and idle is unusual.</summary>
    [Fact]
    public void TestWarnings()
    {
        string splitId = Guid.NewGuid().ToString();
        InternalSourceSplitMetricGroup metricGroup = InternalSourceSplitMetricGroup.Wrap(
            UnregisteredMetricGroups.CreateUnregisteredOperatorMetricGroup(), _clock, splitId, () => 7);
        using var logger = new LoggerAuditing(typeof(InternalSourceSplitMetricGroup), LogLevel.Warning);
        metricGroup.MarkPaused();
        metricGroup.MarkNotPaused();
        metricGroup.MarkIdle();
        metricGroup.MarkNotIdle();
        Assert.Empty(GetWarnings());

        metricGroup.MarkPaused();
        metricGroup.MarkIdle();
        Assert.Equal([$"[{splitId}] Split marked idle while still paused"], GetWarnings());
        metricGroup.MarkPaused();
        Assert.Equal(
            [
                $"[{splitId}] Split marked idle while still paused",
                $"[{splitId}] Split marked paused while still idle",
            ],
            GetWarnings());

        IEnumerable<string> GetWarnings() => logger.Messages.Where(message => message.Contains(splitId));
    }

    private void AssertTimes(long pausedTime, long idleTime, double activeTime)
    {
        Assert.Equal(pausedTime, _metricGroup.AccumulatedPausedTime);
        Assert.Equal(idleTime, _metricGroup.AccumulatedIdleTime);
        Assert.Equal(activeTime, _metricGroup.AccumulatedActiveTime);
    }

    private void AssertState(bool isPaused, bool isIdle)
    {
        Assert.Equal(isPaused, _metricGroup.IsPaused);
        Assert.Equal(isIdle, _metricGroup.IsIdle);
        Assert.Equal(!isPaused && !isIdle, _metricGroup.IsActive);
    }
}
