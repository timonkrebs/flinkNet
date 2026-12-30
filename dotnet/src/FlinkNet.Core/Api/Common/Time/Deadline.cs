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
using FlinkNet.Annotations;
using FlinkNet.Util.Clocks;

namespace FlinkNet.Api.Common.Time;

/// <summary>This class stores a deadline, as obtained via <see cref="Now"/> or from
/// <see cref="Plus"/>.</summary>
[Internal]
public sealed class Deadline
{
    /// <summary>The deadline, relative to <see cref="Clock.RelativeTimeNanos"/>.</summary>
    private readonly long _timeNanos;

    /// <summary>Clock providing the time for this deadline.</summary>
    private readonly Clock _clock;

    private Deadline(long deadline, Clock clock)
    {
        _timeNanos = deadline;
        _clock = clock;
    }

    /// <summary>Returns whether there is any time left between the deadline and now.</summary>
    public bool HasTimeLeft => !IsOverdue;

    /// <summary>Determines whether the deadline is in the past, i.e. whether the time left is zero or
    /// negative.</summary>
    public bool IsOverdue => _timeNanos <= _clock.RelativeTimeNanos();

    /// <summary>
    /// Constructs a <see cref="Deadline"/> that has now as the deadline. Use this and then extend via
    /// <see cref="Plus"/> to specify a deadline in the future.
    /// </summary>
    public static Deadline Now() => FromNow(TimeSpan.Zero);

    /// <summary>Constructs a Deadline that is a given duration after now.</summary>
    public static Deadline FromNow(TimeSpan duration) => FromNowWithClock(duration, SystemClock.Instance);

    /// <summary>
    /// Constructs a Deadline that is a given duration after now, where now and all other times from this
    /// deadline are defined by the given <see cref="Clock"/>.
    /// </summary>
    /// <param name="duration">Duration for this deadline.</param>
    /// <param name="clock">Time provider for this deadline.</param>
    public static Deadline FromNowWithClock(TimeSpan duration, Clock clock) =>
        new(Add(clock.RelativeTimeNanos(), duration), clock);

    public Deadline Plus(TimeSpan other) => new(Add(_timeNanos, other), _clock);

    /// <summary>Returns the time left between the deadline and now. The result is negative if the deadline
    /// has passed.</summary>
    public TimeSpan TimeLeft() => ToTimeSpan(checked(_timeNanos - _clock.RelativeTimeNanos()));

    /// <summary>
    /// Returns the time left between the deadline and now. If no time is left, a
    /// <see cref="TimeoutException"/> will be thrown.
    /// </summary>
    /// <exception cref="TimeoutException">if no time is left</exception>
    public TimeSpan TimeLeftIfAny()
    {
        long nanos = checked(_timeNanos - _clock.RelativeTimeNanos());
        return nanos > 0 ? ToTimeSpan(nanos) : throw new TimeoutException();
    }

    public override string ToString() =>
        (DateTime.Now + TimeLeft()).ToString("yyyy-MM-dd'T'HH:mm:ss.fffffff", CultureInfo.InvariantCulture);

    /// <summary>Adds a duration to a time in nanoseconds. A result that is too large becomes the largest
    /// possible time.</summary>
    private static long Add(long timeNanos, TimeSpan duration)
    {
        Int128 result = timeNanos + ((Int128)duration.Ticks * TimeSpan.NanosecondsPerTick);
        return (long)Int128.Clamp(result, long.MinValue, long.MaxValue);
    }

    /// <summary>Converts nanoseconds to a time span. A fraction of a tick counts as a whole one, so that the
    /// time left is not zero before the deadline.</summary>
    private static TimeSpan ToTimeSpan(long nanos)
    {
        (long ticks, long remainder) = Math.DivRem(nanos, TimeSpan.NanosecondsPerTick);
        return TimeSpan.FromTicks(remainder > 0 ? ticks + 1 : ticks);
    }
}
