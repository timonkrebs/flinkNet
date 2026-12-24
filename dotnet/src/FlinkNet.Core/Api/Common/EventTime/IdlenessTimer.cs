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
using FlinkNet.Util;
using FlinkNet.Util.Clocks;

namespace FlinkNet.Api.Common.EventTime;

/// <summary>Finds out whether there was no activity for a certain time. In Java, this class is nested in
/// <c>WatermarksWithIdleness</c>, which is generic.</summary>
[Internal]
internal sealed class IdlenessTimer
{
    /// <summary>The clock used to measure elapsed time.</summary>
    private readonly IRelativeClock _clock;

    /// <summary>The duration before the output is marked as idle.</summary>
    private readonly long _maxIdleTimeNanos;

    /// <summary>Counter to detect change. No problem if it overflows.</summary>
    private long _counter;

    /// <summary>The value of the counter at the last activity check.</summary>
    private long _lastCounter;

    /// <summary>The first time (relative to <see cref="IRelativeClock.RelativeTimeNanos"/>) when the activity
    /// check found that no activity happened since the last check. Special value: 0 = no timer.</summary>
    private long _startOfInactivityNanos;

    public IdlenessTimer(IRelativeClock clock, TimeSpan idleTimeout)
    {
        _clock = clock;

        try
        {
            _maxIdleTimeNanos = TimeUtils.ToNanos(idleTimeout);
        }
        catch (OverflowException)
        {
            _maxIdleTimeNanos = long.MaxValue;
        }
    }

    public void Activity()
    {
        _counter++;
    }

    public bool CheckIfIdle()
    {
        if (_counter != _lastCounter)
        {
            // activity since the last check. we reset the timer
            _lastCounter = _counter;
            _startOfInactivityNanos = 0;
            return false;
        }
        if (_startOfInactivityNanos == 0)
        {
            // first time that we see no activity since the last periodic probe
            // begin the timer
            _startOfInactivityNanos = _clock.RelativeTimeNanos();
            return false;
        }
        return _clock.RelativeTimeNanos() - _startOfInactivityNanos > _maxIdleTimeNanos;
    }
}
