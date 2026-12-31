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

using FlinkNet.Annotations;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Util.Clocks;
using FlinkNet.Util.Concurrent;

namespace FlinkNet.Streaming.Api.Operators.Util;

/// <summary>
/// A <see cref="IRelativeClock"/> whose time progress with respect to the wall clock can be paused and
/// un-paused. It can be paused multiple times. If it is paused N times, it has to be un-paused also N times
/// to resume progress. It can be used by several threads.
/// </summary>
[Internal]
public class PausableRelativeClock(Clock baseClock) : IRelativeClock, TimerGauge.IStartStopListener
{
    private readonly object _lock = new();

    private long _accumulativeBlockedNanoTime;
    private long _currentBlockedNanoTimeStart;

    /// <summary>How many times this clock has been paused.</summary>
    private long _pausedCounter;

    public long RelativeTimeMillis() => RelativeTimeNanos() / 1_000_000;

    public long RelativeTimeNanos()
    {
        using (Synchronized.On(_lock))
        {
            long now = baseClock.RelativeTimeNanos();

            // the relative time is offset by the time this clock has been paused
            return now - GetBlockedTime(now);
        }
    }

    /// <summary>Returns how long this <see cref="PausableRelativeClock"/> has been paused so far.</summary>
    private long GetBlockedTime(long now) =>
        _pausedCounter == 0
            ? _accumulativeBlockedNanoTime
            // this clock is paused right now, so the time since when it was paused has to be added
            : _accumulativeBlockedNanoTime + now - _currentBlockedNanoTimeStart;

    public void Pause()
    {
        using (Synchronized.On(_lock))
        {
            if (_pausedCounter == 0)
            {
                _currentBlockedNanoTimeStart = baseClock.RelativeTimeNanos();
            }

            _pausedCounter++;
        }
    }

    public void UnPause()
    {
        using (Synchronized.On(_lock))
        {
            if (_pausedCounter < 1)
            {
                throw new InvalidOperationException("The clock is not paused.");
            }

            _pausedCounter--;
            if (_pausedCounter == 0)
            {
                _accumulativeBlockedNanoTime += baseClock.RelativeTimeNanos() - _currentBlockedNanoTimeStart;
            }
        }
    }

    public void MarkStart() => Pause();

    public void MarkEnd() => UnPause();
}
