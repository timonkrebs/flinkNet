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

using FlinkNet.Metrics;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Util.Clocks;
using Xunit;

namespace FlinkNet.Tests.Runtime.Metrics;

/// <summary>Tests for <see cref="TimerGauge"/>.</summary>
public class TimerGaugeTest
{
    private const long Sleep = 10;

    private const long UpdateIntervalMillis = IView.UpdateIntervalSeconds * 1000;

    private readonly ManualClock _clock = new(42_000_000);

    [Fact]
    public void TestBasicUsage()
    {
        var gauge = new TimerGauge(_clock, IView.UpdateIntervalSeconds);

        gauge.Update();
        Assert.Equal(0, gauge.GetValue());
        Assert.Equal(0, gauge.MaxSingleMeasurement);
        Assert.Equal(0, gauge.AccumulatedCount);

        MeasureInOneInterval(gauge, Sleep);
        Assert.Equal(Sleep / IView.UpdateIntervalSeconds, gauge.GetValue());
        Assert.Equal(Sleep, gauge.MaxSingleMeasurement);
        Assert.Equal(Sleep, gauge.AccumulatedCount);

        // Check that the MaxSingleMeasurement can go down after an update
        MeasureInOneInterval(gauge, Sleep / 2);
        Assert.Equal(Sleep / 2, gauge.MaxSingleMeasurement);
        Assert.Equal(Sleep + Sleep / 2, gauge.AccumulatedCount);
    }

    [Fact]
    public void TestUpdateWithoutMarkingEnd()
    {
        var gauge = new TimerGauge(_clock, 2 * IView.UpdateIntervalSeconds);

        AdvanceTime(UpdateIntervalMillis - Sleep);
        gauge.MarkStart();
        AdvanceTime(Sleep);
        gauge.Update();

        Assert.Equal(Sleep / IView.UpdateIntervalSeconds, gauge.GetValue());
        Assert.Equal(Sleep, gauge.MaxSingleMeasurement);

        // keep the measurement going for another update
        AdvanceTime(UpdateIntervalMillis);
        gauge.Update();

        Assert.Equal((Sleep + UpdateIntervalMillis) / (2 * IView.UpdateIntervalSeconds), gauge.GetValue());
        // max single measurement is now spanning two updates
        Assert.Equal(Sleep + UpdateIntervalMillis, gauge.MaxSingleMeasurement);
        Assert.Equal(Sleep + UpdateIntervalMillis, gauge.AccumulatedCount);
    }

    [Fact]
    public void TestGetWithoutUpdate()
    {
        var gauge = new TimerGauge(_clock);

        gauge.MarkStart();
        AdvanceTime(Sleep);

        Assert.Equal(0, gauge.GetValue());

        gauge.MarkEnd();

        Assert.Equal(0, gauge.GetValue());
        Assert.Equal(0, gauge.MaxSingleMeasurement);
    }

    [Fact]
    public void TestUpdateBeforeMarkingEnd()
    {
        // this timer gauge measures 2 update intervals
        var gauge = new TimerGauge(_clock, 2 * IView.UpdateIntervalSeconds);

        // interval 1
        AdvanceTime(UpdateIntervalMillis - Sleep);
        gauge.MarkStart();
        AdvanceTime(Sleep);
        gauge.Update();

        // interval 2
        AdvanceTime(Sleep);
        gauge.MarkEnd();
        AdvanceTime(UpdateIntervalMillis - Sleep);
        gauge.Update();

        Assert.Equal(Sleep / IView.UpdateIntervalSeconds, gauge.GetValue());
        Assert.Equal(2 * Sleep, gauge.MaxSingleMeasurement);
    }

    [Fact]
    public void TestLargerTimespan()
    {
        var gauge = new TimerGauge(_clock, 2 * IView.UpdateIntervalSeconds);

        MeasureInOneInterval(gauge, Sleep);
        Assert.Equal(Sleep / IView.UpdateIntervalSeconds, gauge.GetValue());
        Assert.Equal(Sleep, gauge.MaxSingleMeasurement);
        Assert.Equal(Sleep, gauge.AccumulatedCount);

        AdvanceTime(UpdateIntervalMillis - Sleep);
        gauge.Update();

        // One sleep in 2 intervals
        Assert.Equal(Sleep / (IView.UpdateIntervalSeconds * 2), gauge.GetValue());
        Assert.Equal(0, gauge.MaxSingleMeasurement);
        Assert.Equal(Sleep, gauge.AccumulatedCount);

        // One sleep in each interval
        MeasureInOneInterval(gauge, Sleep);
        MeasureInOneInterval(gauge, Sleep);
        Assert.Equal(Sleep / IView.UpdateIntervalSeconds, gauge.GetValue());

        // Check that the MaxSingleMeasurement can go down after an update
        MeasureInOneInterval(gauge, Sleep / 2);
        Assert.Equal(Sleep / 2, gauge.MaxSingleMeasurement);
        Assert.Equal(3 * Sleep + Sleep / 2, gauge.AccumulatedCount);
    }

    [Fact]
    public void TestListeners()
    {
        var gauge = new TimerGauge(SystemClock.Instance, IView.UpdateIntervalSeconds);
        var listener1 = new TestStartStopListener();
        var listener2 = new TestStartStopListener();

        gauge.RegisterListener(listener1);

        gauge.MarkStart();
        listener1.AssertCounts(1, 0);
        gauge.MarkEnd();
        listener1.AssertCounts(1, 1);

        gauge.MarkStart();
        gauge.RegisterListener(listener2);
        listener1.AssertCounts(2, 1);
        listener2.AssertCounts(1, 0);

        gauge.MarkEnd();
        listener1.AssertCounts(2, 2);
        listener2.AssertCounts(1, 1);

        gauge.MarkStart();
        gauge.UnregisterListener(listener1);
        listener1.AssertCounts(3, 3);
        listener2.AssertCounts(2, 1);

        gauge.MarkEnd();
        listener2.AssertCounts(2, 2);

        gauge.UnregisterListener(listener2);

        gauge.MarkStart();
        gauge.MarkEnd();
        listener1.AssertCounts(3, 3);
        listener2.AssertCounts(2, 2);
    }

    /// <summary>Not in Java: a second start or end doesn't change anything.</summary>
    [Fact]
    public void TestRepeatedMarks()
    {
        var gauge = new TimerGauge(_clock, IView.UpdateIntervalSeconds);
        gauge.MarkEnd();
        Assert.False(gauge.IsMeasuring);
        gauge.MarkStart();
        AdvanceTime(Sleep);
        gauge.MarkStart();
        Assert.True(gauge.IsMeasuring);
        AdvanceTime(Sleep);
        gauge.MarkEnd();
        AdvanceTime(Sleep);
        gauge.MarkEnd();
        Assert.False(gauge.IsMeasuring);
        Assert.Equal(2 * Sleep, gauge.Count);
        Assert.Equal(2 * Sleep, gauge.AccumulatedCount);
    }

    private void MeasureInOneInterval(TimerGauge gauge, long milliseconds)
    {
        gauge.MarkStart();
        AdvanceTime(milliseconds);
        gauge.MarkEnd();
        AdvanceTime(UpdateIntervalMillis - milliseconds);
        gauge.Update();
    }

    private void AdvanceTime(long milliseconds) =>
        _clock.AdvanceTime(TimeSpan.FromMilliseconds(milliseconds));

    private sealed class TestStartStopListener : TimerGauge.IStartStopListener
    {
        private long _startCount;
        private long _endCount;

        public void MarkStart() => _startCount++;

        public void MarkEnd() => _endCount++;

        public void AssertCounts(long expectedStart, long expectedEnd)
        {
            Assert.Equal(expectedStart, _startCount);
            Assert.Equal(expectedEnd, _endCount);
        }
    }
}
