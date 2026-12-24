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
using FlinkNet.Api.Common.EventTime;
using Xunit;

namespace FlinkNet.Tests.Api.Common.EventTime;

/// <summary>Tests for the <see cref="Watermark"/> class.</summary>
public class WatermarkTest
{
    /// <summary>Like Zurich: one hour ahead of UTC, two hours in summer.</summary>
    private static readonly TimeZoneInfo Zurich = TimeZoneInfo.CreateCustomTimeZone(
        "Zurich",
        TimeSpan.FromHours(1),
        displayName: null,
        standardDisplayName: null,
        daylightDisplayName: null,
        [
            TimeZoneInfo.AdjustmentRule.CreateAdjustmentRule(
                new DateTime(1981, 1, 1),
                DateTime.MaxValue.Date,
                TimeSpan.FromHours(1),
                TimeZoneInfo.TransitionTime.CreateFloatingDateRule(
                    new DateTime(1, 1, 1, 2, 0, 0), 3, 5, DayOfWeek.Sunday),
                TimeZoneInfo.TransitionTime.CreateFloatingDateRule(
                    new DateTime(1, 1, 1, 3, 0, 0), 10, 5, DayOfWeek.Sunday)),
        ]);

    /// <summary>Like New York in winter: five hours behind UTC.</summary>
    private static readonly TimeZoneInfo NewYork =
        TimeZoneInfo.CreateCustomTimeZone("New York", TimeSpan.FromHours(-5), null, null);

    /// <summary>The expected values are from Java.</summary>
    [Theory]
    [InlineData(0, "1970-01-01 00:00:00.000")]
    [InlineData(-1, "1969-12-31 23:59:59.999")]
    [InlineData(1_782_338_400_123, "2026-06-24 22:00:00.123")]
    // the first and the last watermark of a stream
    [InlineData(long.MinValue, "292269055-12-02 16:47:04.192")]
    [InlineData(long.MaxValue, "292278994-08-17 07:12:55.807")]
    // the end of DateTime
    [InlineData(253_402_300_799_999, "9999-12-31 23:59:59.999")]
    [InlineData(253_402_300_800_000, "10000-01-01 00:00:00.000")]
    // the change from the Julian to the Gregorian calendar
    [InlineData(-12_219_292_800_000, "1582-10-15 00:00:00.000")]
    [InlineData(-12_219_292_800_001, "1582-10-04 23:59:59.999")]
    // the first years after and before Christ
    [InlineData(-62_135_596_800_000, "0001-01-03 00:00:00.000")]
    [InlineData(-62_135_769_600_000, "0001-01-01 00:00:00.000")]
    [InlineData(-62_198_755_200_000, "0002-01-03 00:00:00.000")]
    public void TestFormattedTimestamp(long timestamp, string expected)
    {
        Assert.Equal(expected, new Watermark(timestamp).GetFormattedTimestamp(TimeZoneInfo.Utc));
    }

    /// <summary>The expected values are from Java.</summary>
    [Theory]
    [InlineData(0, "1970-01-01 01:00:00.000", "1969-12-31 19:00:00.000")]
    [InlineData(1_782_338_400_123, "2026-06-25 00:00:00.123", "2026-06-24 17:00:00.123")]
    [InlineData(long.MinValue, "292269055-12-02 17:47:04.192", "292269055-12-02 11:47:04.192")]
    [InlineData(long.MaxValue, "292278994-08-17 08:12:55.807", "292278994-08-17 02:12:55.807")]
    [InlineData(253_402_300_799_999, "10000-01-01 00:59:59.999", "9999-12-31 18:59:59.999")]
    [InlineData(253_402_300_800_000, "10000-01-01 01:00:00.000", "9999-12-31 19:00:00.000")]
    [InlineData(-12_219_292_800_000, "1582-10-15 01:00:00.000", "1582-10-04 19:00:00.000")]
    [InlineData(-12_219_292_800_001, "1582-10-15 00:59:59.999", "1582-10-04 18:59:59.999")]
    [InlineData(-62_135_769_600_000, "0001-01-01 01:00:00.000", "0001-12-31 19:00:00.000")]
    public void TestFormattedTimestampInTimeZone(long timestamp, string zurich, string newYork)
    {
        Assert.Equal(zurich, new Watermark(timestamp).GetFormattedTimestamp(Zurich));
        Assert.Equal(newYork, new Watermark(timestamp).GetFormattedTimestamp(NewYork));
    }

    /// <summary>Neither the local time zone nor the culture can make the formatting fail.</summary>
    [Theory]
    [InlineData("en-US")]
    [InlineData("ar-SA")]
    [InlineData("th-TH")]
    [InlineData("sv-SE")] // another minus sign
    [InlineData("fi-FI")] // another time separator
    public void TestToString(string culture)
    {
        CultureInfo previous = CultureInfo.CurrentCulture;
        CultureInfo.CurrentCulture = new CultureInfo(culture);
        try
        {
            string local = DateTimeOffset.FromUnixTimeMilliseconds(-1_500)
                .ToLocalTime()
                .ToString("yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture);
            Assert.Equal(local, new Watermark(-1_500).GetFormattedTimestamp());
            Assert.Equal($"Watermark @ -1500 ({local})", new Watermark(-1_500).ToString());
            Assert.StartsWith(
                "Watermark @ 9223372036854775807 (292278994-08-1", Watermark.MaxWatermark.ToString());
            Assert.StartsWith(
                "Watermark @ -9223372036854775808 (292269055-12-0", new Watermark(long.MinValue).ToString());
        }
        finally
        {
            CultureInfo.CurrentCulture = previous;
        }
    }

    [Fact]
    public void TestEquality()
    {
        var watermark = new Watermark(4_294_967_296 * 5);

        Assert.Equal(new Watermark(4_294_967_296 * 5), watermark);
        Assert.Equal(5, watermark.GetHashCode()); // Java's Long.hashCode
        Assert.NotEqual(new Watermark(5), watermark);
        Assert.False(watermark.Equals(null));
        Assert.False(watermark.Equals(4_294_967_296 * 5));
        Assert.Equal(new Watermark(long.MaxValue), Watermark.MaxWatermark);
    }
}
