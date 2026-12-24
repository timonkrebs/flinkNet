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
using FlinkNet.Util;

namespace FlinkNet.Api.Common.EventTime;

/// <summary>
/// Watermarks are the progress indicators in the data streams. A watermark signifies that no events with a
/// timestamp smaller or equal to the watermark's time will occur after the watermark. A watermark with
/// timestamp <i>T</i> indicates that the stream's event time has progressed to time <i>T</i>.
///
/// <para>Watermarks are created at the sources and propagate through the streams and operators.</para>
///
/// <para>In some cases a watermark is only a heuristic, meaning some events with a lower timestamp may
/// still follow. In that case, it is up to the logic of the operators to decide what to do with the "late
/// events". Operators can for example ignore these late events, route them to a different stream, or send
/// update to their previously emitted results.</para>
///
/// <para>When a source reaches the end of the input, it emits a final watermark with timestamp
/// <see cref="long.MaxValue"/>, indicating the "end of time".</para>
///
/// <para>Note: A stream's time starts with a watermark of <see cref="long.MinValue"/>. That means that all
/// records in the stream with a timestamp of <see cref="long.MinValue"/> are immediately late.</para>
/// </summary>
[Public]
public sealed class Watermark
{
    /// <summary>The watermark that signifies end-of-event-time.</summary>
    public static readonly Watermark MaxWatermark = new(long.MaxValue);

    private const long MillisPerDay = 24 * 60 * 60 * 1000;

    /// <summary>1582-10-15, the first day of the Gregorian calendar.</summary>
    private const long GregorianStart = -141_427 * MillisPerDay;

    /// <summary>1900-01-01, the start of the time zone rules in Java.</summary>
    private const long TimeZoneRulesStart = -25_567 * MillisPerDay;

    /// <summary>Creates a new watermark with the given timestamp in milliseconds.</summary>
    public Watermark(long timestamp)
    {
        Timestamp = timestamp;
    }

    /// <summary>The timestamp of the watermark in milliseconds.</summary>
    public long Timestamp { get; }

    /// <summary>Formats the timestamp of this watermark, assuming it is a millisecond timestamp. The returned
    /// format is "yyyy-MM-dd HH:mm:ss.SSS", in the local time zone.</summary>
    public string GetFormattedTimestamp() => GetFormattedTimestamp(TimeZoneInfo.Local);

    /// <summary>
    /// PORT NOTE: a <see cref="DateTime"/> ends with the year 9999, but the first and the last watermark of a
    /// stream are about 292 million years away from now. Therefore, this formats a date near 1970, which is
    /// away from the timestamp by a number of years after which the calendar repeats itself. As in Java,
    /// dates before 1582-10-15 are in the Julian calendar, and a year before Christ is not marked as such.
    /// </summary>
    internal string GetFormattedTimestamp(TimeZoneInfo timeZone)
    {
        TimeSpan offset = GetUtcOffset(timeZone);
        bool isGregorian = Timestamp >= GregorianStart - TimeUtils.ToMillis(offset);
        Calendar calendar = isGregorian ? new GregorianCalendar() : new JulianCalendar();
        (int cycleYears, int cycleDays) = isGregorian ? (400, 146_097) : (4, 1_461);

        (long cycles, long millis) = Math.DivRem(Timestamp, cycleDays * MillisPerDay);
        DateTime date = DateTime.UnixEpoch + TimeUtils.FromMillis(millis) + offset;
        long year = calendar.GetYear(date) + (cycles * cycleYears);
        long yearOfEra = year > 0 ? year : 1 - year;
        int month = calendar.GetMonth(date);
        int day = calendar.GetDayOfMonth(date);
        return string.Create(
            CultureInfo.InvariantCulture, $"{yearOfEra:D4}-{month:D2}-{day:D2} {date:HH:mm:ss.fff}");
    }

    /// <summary>The offset of the time zone, without summer time for timestamps before 1900 (as in Java) and
    /// after the year 9999.</summary>
    private TimeSpan GetUtcOffset(TimeZoneInfo timeZone) =>
        Timestamp >= TimeZoneRulesStart && Timestamp <= DateTimeOffset.MaxValue.ToUnixTimeMilliseconds()
            ? timeZone.GetUtcOffset(DateTimeOffset.FromUnixTimeMilliseconds(Timestamp))
            : timeZone.BaseUtcOffset;

    public override bool Equals(object? obj) => obj is Watermark other && other.Timestamp == Timestamp;

    public override int GetHashCode() => JavaPrimitives.HashCode(Timestamp);

    public override string ToString() =>
        string.Create(CultureInfo.InvariantCulture, $"Watermark @ {Timestamp} ({GetFormattedTimestamp()})");
}
