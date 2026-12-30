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

using FlinkNet.Runtime.Throughput;
using FlinkNet.Util.Clocks;
using Xunit;

namespace FlinkNet.Tests.Runtime.Throughput;

/// <summary>Test for <see cref="ThroughputCalculator"/>.</summary>
public class ThroughputCalculatorTest
{
    private readonly ManualClock _clock = new();

    private readonly ThroughputCalculator _throughputCalculator;

    public ThroughputCalculatorTest() => _throughputCalculator = new ThroughputCalculator(_clock);

    [Fact]
    public void TestCorrectThroughputCalculation()
    {
        _throughputCalculator.IncomingDataSize(6666);
        AdvanceTime(1);
        _throughputCalculator.IncomingDataSize(3333);
        AdvanceTime(33);
        _throughputCalculator.IncomingDataSize(1);
        AdvanceTime(66);

        Assert.Equal(10_000L * 1_000 / 100, _throughputCalculator.CalculateThroughput());
    }

    [Fact]
    public void TestResetValueAfterCalculation()
    {
        _throughputCalculator.IncomingDataSize(666);
        AdvanceTime(100);

        Assert.Equal(6660L, _throughputCalculator.CalculateThroughput());
        // It should be the same as previous time.
        Assert.Equal(6660L, _throughputCalculator.CalculateThroughput());

        AdvanceTime(1);
        Assert.Equal(0L, _throughputCalculator.CalculateThroughput());
    }

    [Fact]
    public void TestIgnoringIdleTime()
    {
        _throughputCalculator.IncomingDataSize(7);
        AdvanceTime(1);
        _throughputCalculator.PauseMeasurement();
        // This will be ignored because it is in idle now.
        AdvanceTime(9);
        // This should resume the measurement time.
        _throughputCalculator.IncomingDataSize(3);
        AdvanceTime(1);

        Assert.Equal(5L * 1_000, _throughputCalculator.CalculateThroughput());
    }

    [Fact]
    public void TestCalculationDuringIdleTime()
    {
        _throughputCalculator.IncomingDataSize(10);
        AdvanceTime(1);
        _throughputCalculator.PauseMeasurement();
        // This will be ignored because it is in idle now.
        AdvanceTime(9);

        Assert.Equal(10L * 1_000, _throughputCalculator.CalculateThroughput());
    }

    [Fact]
    public void TestMultiplyIdleEnd()
    {
        _throughputCalculator.IncomingDataSize(10);
        for (int i = 0; i < 3; i++)
        {
            // It won't be ignored.
            AdvanceTime(3);
            _throughputCalculator.ResumeMeasurement();
        }
        AdvanceTime(1);

        // ResumeMeasurement should not reset the time because PauseMeasurement was not called.
        Assert.Equal(1_000L, _throughputCalculator.CalculateThroughput());
    }

    [Fact]
    public void TestNotRestartTimerOnCalculationDuringIdleTime()
    {
        _throughputCalculator.PauseMeasurement();

        // Should not resume measurement.
        _throughputCalculator.CalculateThroughput();

        // This will be ignored because it is still in idle.
        AdvanceTime(9);

        // Resume measurement.
        _throughputCalculator.IncomingDataSize(10);
        AdvanceTime(1);

        Assert.Equal(10L * 1_000, _throughputCalculator.CalculateThroughput());
    }

    /// <summary>Not in Java: pausing twice doesn't change anything.</summary>
    [Fact]
    public void TestPauseTwice()
    {
        AdvanceTime(1000);
        _throughputCalculator.IncomingDataSize(10);
        AdvanceTime(2);
        _throughputCalculator.PauseMeasurement();
        AdvanceTime(9);
        _throughputCalculator.PauseMeasurement();

        Assert.Equal(5L * 1_000, _throughputCalculator.CalculateThroughput());
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestInvalidArguments()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => _throughputCalculator.CalculateThroughput(-1, 1));
        Assert.Throws<ArgumentOutOfRangeException>(() => _throughputCalculator.CalculateThroughput(1, -1));
    }

    private void AdvanceTime(int milliseconds) => _clock.AdvanceTime(TimeSpan.FromMilliseconds(milliseconds));
}
