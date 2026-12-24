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

using System.Collections;
using System.Collections.Concurrent;
using System.Globalization;
using System.Numerics;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Util;

/// <summary>Tests for <see cref="JavaPrimitives"/>; every expected value was produced on a
/// JDK.</summary>
public class JavaPrimitivesTest
{
    [Fact]
    public void TestBooleanHashCode()
    {
        Assert.Equal(1231, JavaPrimitives.HashCode(true));
        Assert.Equal(1237, JavaPrimitives.HashCode(false));
    }

    [Fact]
    public void TestLongHashCode()
    {
        Assert.Equal(0, JavaPrimitives.HashCode(-1L));
        Assert.Equal(-2147483648, JavaPrimitives.HashCode(long.MaxValue));
        Assert.Equal(256, JavaPrimitives.HashCode(1L << 40));
    }

    [Fact]
    public void TestFloatingPointHashCode()
    {
        Assert.Equal(1069547520, JavaPrimitives.HashCode(1.5f));
        Assert.Equal(-2147483648, JavaPrimitives.HashCode(-0.0f));
        Assert.Equal(2143289344, JavaPrimitives.HashCode(float.NaN));

        Assert.Equal(1073217536, JavaPrimitives.HashCode(1.5));
        Assert.Equal(-2147483648, JavaPrimitives.HashCode(-0.0));
        Assert.Equal(0, JavaPrimitives.HashCode(0.0));
        Assert.Equal(2146959360, JavaPrimitives.HashCode(double.NaN));
    }

    [Fact]
    public void TestStringHashCode()
    {
        Assert.Equal(0, JavaPrimitives.HashCode(string.Empty));
        Assert.Equal(96354, JavaPrimitives.HashCode("abc"));
        Assert.Equal(27236, JavaPrimitives.HashCode("é中"));
        Assert.Equal(768645004, JavaPrimitives.HashCode("the quick brown fox jumps over"));
        Assert.Throws<ArgumentNullException>(() => JavaPrimitives.HashCode((string)null!));
    }

    [Theory]
    [InlineData("0", 0)]
    [InlineData("-1", -1)]
    [InlineData("255", 255)]
    [InlineData("-4294967296", -31)]
    [InlineData("9223372036854775808", -2147483648)]
    [InlineData("1267650600228229401496703217721", 489001)]
    [InlineData("-1267650600228229401496703217721", -489001)]
    public void TestBigIntegerHashCode(string number, int expected)
    {
        BigInteger value = BigInteger.Parse(number, CultureInfo.InvariantCulture);
        Assert.Equal(expected, JavaPrimitives.HashCode(value));
        Assert.Equal(expected, JavaPrimitives.ObjectHashCode(value));
    }

    /// <summary>A number with more than 64 bytes: the sum of its int digits times powers of 31.</summary>
    [Fact]
    public void TestHashCodeOfLargeBigInteger()
    {
        BigInteger value = 0;
        int expected = 0;
        for (int i = 1; i <= 40; i++)
        {
            value = (value << 32) + i;
            expected = unchecked((31 * expected) + i);
        }
        Assert.Equal(expected, JavaPrimitives.HashCode(value));
        Assert.Equal(-expected, JavaPrimitives.HashCode(-value));
    }

    /// <summary>Unlike in Java, trailing zeros do not matter. The expected values are those of numbers
    /// without trailing zeros after the decimal point.</summary>
    [Theory]
    [InlineData("0", 0)]
    [InlineData("0.00", 0)]
    [InlineData("1.5", 466)]
    [InlineData("1.500", 466)]
    [InlineData("-1.5", -464)]
    [InlineData("100", 3100)]
    [InlineData("100.00", 3100)]
    [InlineData("4294967296.1", 9642)]
    [InlineData("18446744073709551616", 29791)]
    [InlineData("79228162514264337593543950335", -30783)]
    [InlineData("-7922816251426433759354.3950335", 30790)]
    public void TestDecimalHashCode(string number, int expected)
    {
        decimal value = decimal.Parse(number, CultureInfo.InvariantCulture);
        Assert.Equal(expected, JavaPrimitives.HashCode(value));
        Assert.Equal(expected, JavaPrimitives.ObjectHashCode(value));
    }

    [Theory]
    [InlineData("2026-12-24T10:15:30.1234567", 4150040, 1994637610, 1994166834, -495535562)]
    [InlineData("9999-12-31T23:59:59.9999999", 20470559, -1857113848, -1871255017, -540382375)]
    [InlineData("0001-01-01T00:00:00", 2113, 0, 2113, 2006054641)]
    public void TestDateAndTimeHashCode(
        string text, int expectedDate, int expectedTime, int expectedDateTime, int expectedInstant)
    {
        DateTime dateTime = DateTime.Parse(text, CultureInfo.InvariantCulture);
        DateOnly date = DateOnly.FromDateTime(dateTime);
        TimeOnly time = TimeOnly.FromDateTime(dateTime);
        var instant = new DateTimeOffset(dateTime, TimeSpan.Zero);

        Assert.Equal(expectedDate, JavaPrimitives.HashCode(date));
        Assert.Equal(expectedTime, JavaPrimitives.HashCode(time));
        Assert.Equal(expectedDateTime, JavaPrimitives.HashCode(dateTime));
        Assert.Equal(expectedInstant, JavaPrimitives.HashCode(instant));
        Assert.Equal(expectedDate, JavaPrimitives.ObjectHashCode(date));
        Assert.Equal(expectedTime, JavaPrimitives.ObjectHashCode(time));
        Assert.Equal(expectedDateTime, JavaPrimitives.ObjectHashCode(dateTime));
        Assert.Equal(expectedInstant, JavaPrimitives.ObjectHashCode(instant));
    }

    [Theory]
    [InlineData(0L, 0)]
    [InlineData(15_000_000L, -269803775)]
    [InlineData(-15_000_000L, -269803775)]
    [InlineData(-8_640_000_000_000L, 863999)]
    [InlineData(-1L, -539612652)]
    [InlineData(long.MinValue, -207189709)]
    public void TestTimeSpanHashCode(long ticks, int expected)
    {
        Assert.Equal(expected, JavaPrimitives.HashCode(new TimeSpan(ticks)));
        Assert.Equal(expected, JavaPrimitives.ObjectHashCode(new TimeSpan(ticks)));
    }

    [Fact]
    public void TestGuidHashCode()
    {
        Guid value = Guid.Parse("f81d4fae-7dec-11d0-a765-00a0c91e6bf6");
        Assert.Equal(-343263960, JavaPrimitives.HashCode(value));
        Assert.Equal(-343263960, JavaPrimitives.ObjectHashCode(value));
    }

    [Fact]
    public void TestGetUnscaledValue()
    {
        Assert.Equal(150, JavaPrimitives.GetUnscaledValue(1.50m));
        Assert.Equal(-15, JavaPrimitives.GetUnscaledValue(-1.5m));
        Assert.Equal(0, JavaPrimitives.GetUnscaledValue(-0.0m));
        Assert.Equal(
            Int128.Parse("-79228162514264337593543950335", CultureInfo.InvariantCulture),
            JavaPrimitives.GetUnscaledValue(decimal.MinValue));
        Assert.Equal((Int128)uint.MaxValue << 32, JavaPrimitives.GetUnscaledValue(18446744069414584320m));
    }

    /// <summary>Dates and times are in the ISO 8601 format in every culture. .NET's own format has no
    /// fractions of a second.</summary>
    [Fact]
    public void TestDatesAndTimesToString()
    {
        DateTime value = new DateTime(2026, 2, 3, 4, 5, 6).AddTicks(1234500);

        Assert.Equal("2026-02-03T04:05:06.12345", JavaPrimitives.DeepToString(value));
        Assert.Equal(
            "2026-02-03T04:05:06.12345Z",
            JavaPrimitives.DeepToString(DateTime.SpecifyKind(value, DateTimeKind.Utc)));
        Assert.Equal(
            "2026-02-03T04:05:06.12345-03:30",
            JavaPrimitives.DeepToString(new DateTimeOffset(value, new TimeSpan(-3, -30, 0))));
        Assert.Equal("0001-01-01T00:00:00", JavaPrimitives.DeepToString(DateTime.MinValue));
        Assert.Equal("2026-02-03", JavaPrimitives.DeepToString(DateOnly.FromDateTime(value)));
        Assert.Equal("04:05:06.12345", JavaPrimitives.DeepToString(TimeOnly.FromDateTime(value)));
        Assert.Equal(
            "[14:05:06, 1.50]", JavaPrimitives.DeepToString(new object[] { new TimeOnly(14, 5, 6), 1.50m }));
    }

    /// <summary>The strings of Java's lists, sets and maps (outcomes verified on a JDK).</summary>
    [Fact]
    public void TestCollectionsToString()
    {
        var map = new Dictionary<object, object?>
        {
            ["k"] = 1.0,
            [2] = null,
            ["list"] = new List<object> { true },
        };

        Assert.Equal(
            "[1, 2.0, a, null]", JavaPrimitives.DeepToString(new List<object?> { 1, 2.0, "a", null }));
        Assert.Equal("[1, 2]", JavaPrimitives.DeepToString(new HashSet<int> { 1, 2 }));
        Assert.Equal("[]", JavaPrimitives.DeepToString(new Queue<int>()));
        Assert.Equal("{k=1.0, 2=null, list=[true]}", JavaPrimitives.DeepToString(map));
        Assert.Equal("{}", JavaPrimitives.DeepToString(new SortedDictionary<int, int>()));
        Assert.Equal(
            "{a=1}", JavaPrimitives.DeepToString(new ConcurrentDictionary<string, int> { ["a"] = 1 }));
        Assert.Equal(
            "[[1], {a=1}]",
            JavaPrimitives.DeepToString(new object[] { new List<int> { 1 }, new Hashtable { ["a"] = 1 } }));

        // strings and types with a string of their own are not listed
        Assert.Equal("[ab, own]", JavaPrimitives.DeepToString(new List<object> { "ab", new OwnString() }));

        // Java: "[(this Collection)]"
        var self = new List<object>();
        self.Add(self);
        Assert.Equal("[[...]]", JavaPrimitives.DeepToString(self));
        map["self"] = map;
        Assert.Equal("{k=1.0, 2=null, list=[true], self={...}}", JavaPrimitives.DeepToString(map));
    }

    /// <summary>Evaluating a lazy sequence could have side effects or never end.</summary>
    [Fact]
    public void TestLazySequencesAreNotEvaluated()
    {
        bool isEvaluated = false;
        IEnumerable<int> CreateSequence()
        {
            isEvaluated = true;
            yield return 1;
        }

        IEnumerable<int> sequence = CreateSequence();
        Assert.Equal($"[{sequence}]", JavaPrimitives.DeepToString(new object[] { sequence }));
        Assert.False(isEvaluated);
    }

    private sealed class OwnString : List<int>
    {
        public override string ToString() => "own";
    }

    /// <summary>Java's boxed equals and hashCode (values from a JDK).</summary>
    [Fact]
    public void TestObjectEqualsAndHashCode()
    {
        Assert.False(JavaPrimitives.ObjectEquals(-0.0, 0.0));
        Assert.True(JavaPrimitives.ObjectEquals(double.NaN, double.NaN));
        Assert.False(JavaPrimitives.ObjectEquals(-0.0f, 0.0f));
        Assert.False(JavaPrimitives.ObjectEquals(1.0, 1.0f));
        Assert.True(JavaPrimitives.ObjectEquals(null, null));
        Assert.False(JavaPrimitives.ObjectEquals("a", null));
        Assert.True(JavaPrimitives.ObjectEquals("a", "a"));

        Assert.Equal(0, JavaPrimitives.ObjectHashCode(null));
        Assert.Equal(96354, JavaPrimitives.ObjectHashCode("abc"));
        Assert.Equal(1231, JavaPrimitives.ObjectHashCode(true));
        Assert.Equal(65535, JavaPrimitives.ObjectHashCode('￿'));
        Assert.Equal(-1, JavaPrimitives.ObjectHashCode((sbyte)-1));
        Assert.Equal(1368, JavaPrimitives.ObjectHashCode((short)1368));
        Assert.Equal(256, JavaPrimitives.ObjectHashCode(1L << 40));
        Assert.Equal(1069547520, JavaPrimitives.ObjectHashCode(1.5f));
        Assert.Equal(-2147483648, JavaPrimitives.ObjectHashCode(-0.0));
    }

    /// <summary>Like Java's <c>Arrays.deepToString</c>, an array that (indirectly) contains
    /// itself renders the recursive reference as <c>[...]</c> instead of recursing forever,
    /// while an array merely shared twice prints in full (outcomes verified on a JDK).</summary>
    [Fact]
    public void TestDeepToStringDetectsCycles()
    {
        object?[] self = new object?[1];
        self[0] = self;
        Assert.Equal("[[[...]]]", JavaPrimitives.DeepToString(new object?[] { self }));
        Assert.Equal("[[...]]", JavaPrimitives.DeepToString(self));

        object?[] outer = new object?[2];
        object?[] inner = [outer, 1.0];
        outer[0] = inner;
        outer[1] = "x";
        Assert.Equal("[[[...], 1.0], x]", JavaPrimitives.DeepToString(outer));

        object?[] shared = [1];
        Assert.Equal("[[1], [1]]", JavaPrimitives.DeepToString(new object?[] { shared, shared }));

        object?[] mixed = new object?[2];
        mixed[0] = mixed;
        mixed[1] = new[] { 1, 2 };
        Assert.Equal("[[...], [1, 2]]", JavaPrimitives.DeepToString(mixed));
    }

    /// <summary>Java's <c>Double.parseDouble</c> grammar; the expected bits were produced on a
    /// JDK (null: Java throws a NumberFormatException).</summary>
    [Theory]
    [InlineData(" 1.5 ", 0x3ff8000000000000L)]
    [InlineData("\u00011.5\u0001", 0x3ff8000000000000L)]
    [InlineData("1.5d", 0x3ff8000000000000L)]
    [InlineData("1.5F", 0x3ff8000000000000L)]
    [InlineData("+1.5", 0x3ff8000000000000L)]
    [InlineData("1.", 0x3ff0000000000000L)]
    [InlineData("-.5e-3D", unchecked((long)0xbf40624dd2f1a9fcUL))]
    [InlineData("-NaN", 0x7ff8000000000000L)]
    [InlineData("+Infinity", 0x7ff0000000000000L)]
    [InlineData("1e400", 0x7ff0000000000000L)]
    [InlineData("0x1.8p1", 0x4008000000000000L)]
    [InlineData("0X.8P1", 0x3ff0000000000000L)]
    [InlineData("-0x0p0", unchecked((long)0x8000000000000000UL))]
    [InlineData("0x1p-1074", 0x1L)]
    [InlineData("0x1p-1075", 0x0L)]
    [InlineData("0x1.0000000000001p0", 0x3ff0000000000001L)]
    [InlineData("0x1.fffffffffffff8p1023", 0x7ff0000000000000L)]
    [InlineData("1,5", null)]
    [InlineData("1,000.5", null)]
    [InlineData("1_0", null)]
    [InlineData("nan", null)]
    [InlineData("infinity", null)]
    [InlineData("1.5ff", null)]
    [InlineData("", null)]
    [InlineData("  ", null)]
    [InlineData("0x1", null)]
    [InlineData("0x.p1", null)]
    [InlineData(" 1.5", null)]
    [InlineData("1.5e", null)]
    [InlineData("e5", null)]
    [InlineData("١", null)]
    public void TestParseDouble(string value, long? expectedBits)
    {
        if (expectedBits is null)
        {
            Assert.Throws<FormatException>(() => JavaPrimitives.ParseDouble(value));
        }
        else
        {
            Assert.Equal(expectedBits.Value, BitConverter.DoubleToInt64Bits(JavaPrimitives.ParseDouble(value)));
        }
    }

    /// <summary>Java's <c>Float.parseFloat</c> rounds once, directly to float: the exact
    /// halfway value 0x1.ffffffp127 rounds to infinity, while its double approximation, written
    /// in decimal, rounds to the largest float (outcomes verified on a JDK).</summary>
    [Fact]
    public void TestParseFloatRoundsOnce()
    {
        Assert.Equal(float.PositiveInfinity, JavaPrimitives.ParseFloat("0x1.ffffffp127"));
        Assert.Equal(float.MaxValue, JavaPrimitives.ParseFloat("3.4028235677973366E38"));
        Assert.Equal(0.0f, JavaPrimitives.ParseFloat("0x1p-1074"));
        Assert.Equal(1.0f, JavaPrimitives.ParseFloat("0x1.0000000000001p0"));
        Assert.Equal(1.5f, JavaPrimitives.ParseFloat(" 1.5F "));
        Assert.Throws<FormatException>(() => JavaPrimitives.ParseFloat("1,5"));
    }

    /// <summary>Java's white space ends at U+0020.</summary>
    [Theory]
    [InlineData("", "")]
    [InlineData(" \0 ", "")]
    [InlineData("a", "a")]
    [InlineData("\t a b\u001F\r\n", "a b")]
    [InlineData("\u00A0a\u3000", "\u00A0a\u3000")]
    public void TestTrim(string value, string expected) => Assert.Equal(expected, JavaPrimitives.Trim(value));

    /// <summary>Java's collection equality and hashing (values from a JDK): lists are ordered
    /// and equal across implementations; maps and sets compare by content and hash as sums;
    /// elements use Java's equality (so [-0.0] differs from [0.0]); a list never equals a set or
    /// an array; arrays keep identity semantics.</summary>
    [Fact]
    public void TestCollectionEqualsAndHashCode()
    {
        Assert.Equal(994, JavaPrimitives.ObjectHashCode(new List<int> { 1, 2 }));
        Assert.Equal(1058, JavaPrimitives.ObjectHashCode(new List<object?> { null, "a" }));
        Assert.Equal(4930, JavaPrimitives.ObjectHashCode(new List<List<string>> { new() { "a" }, new() }));
        Assert.False(JavaPrimitives.ObjectEquals(new List<int> { 1, 2 }, new List<int> { 2, 1 }));
        Assert.False(JavaPrimitives.ObjectEquals(new List<double> { -0.0 }, new List<double> { 0.0 }));
        Assert.True(JavaPrimitives.ObjectEquals(new List<double> { double.NaN }, new List<double> { double.NaN }));

        Assert.Equal(192, JavaPrimitives.ObjectHashCode(new Dictionary<string, int> { { "a", 1 }, { "b", 2 } }));
        var withNullValue = new Dictionary<string, object?> { { "k", null } };
        Assert.Equal(107, JavaPrimitives.ObjectHashCode(withNullValue));
        Assert.False(JavaPrimitives.ObjectEquals(withNullValue, new Dictionary<string, object?>()));
        Assert.True(JavaPrimitives.ObjectEquals(withNullValue, new Dictionary<string, object?> { { "k", null } }));

        Assert.Equal(3, JavaPrimitives.ObjectHashCode(new HashSet<int> { 1, 2 }));
        Assert.True(JavaPrimitives.ObjectEquals(new HashSet<int> { 1, 2 }, new SortedSet<int> { 2, 1 }));
        Assert.False(JavaPrimitives.ObjectEquals(new List<int> { 1, 2 }, new HashSet<int> { 1, 2 }));
        Assert.False(JavaPrimitives.ObjectEquals(new List<int> { 1, 2 }, new[] { 1, 2 }));
        Assert.False(JavaPrimitives.ObjectEquals(new[] { 1 }, new[] { 1 }));
    }

    /// <summary>Every NaN collapses to the canonical bit pattern.</summary>
    [Fact]
    public void TestCanonicalNaNBits()
    {
        float otherFloatNaN = BitConverter.Int32BitsToSingle(unchecked((int)0xffc00001));
        Assert.True(float.IsNaN(otherFloatNaN));
        Assert.Equal(0x7fc00000, JavaPrimitives.FloatToIntBits(otherFloatNaN));
        Assert.Equal(BitConverter.SingleToInt32Bits(-1.5f), JavaPrimitives.FloatToIntBits(-1.5f));

        double otherDoubleNaN = BitConverter.Int64BitsToDouble(unchecked((long)0xfff8000000000001UL));
        Assert.True(double.IsNaN(otherDoubleNaN));
        Assert.Equal(0x7ff8000000000000L, JavaPrimitives.DoubleToLongBits(otherDoubleNaN));
        Assert.Equal(BitConverter.DoubleToInt64Bits(-1.5), JavaPrimitives.DoubleToLongBits(-1.5));
    }

    /// <summary>Java's <c>Double.toString</c> (JDK 21); the implementation was also checked
    /// against 300,000 JDK-formatted doubles, random bit patterns and decimal values.</summary>
    [Theory]
    [InlineData(1.0, "1.0")]
    [InlineData(100.0, "100.0")]
    [InlineData(0.5, "0.5")]
    [InlineData(-1.25, "-1.25")]
    [InlineData(0.001, "0.001")]
    [InlineData(0.002, "0.002")]
    [InlineData(1e-4, "1.0E-4")]
    [InlineData(1.23e-4, "1.23E-4")]
    [InlineData(9999999.0, "9999999.0")]
    [InlineData(1e7, "1.0E7")]
    [InlineData(12345678.9, "1.23456789E7")]
    [InlineData(1e16, "1.0E16")]
    [InlineData(1e22, "1.0E22")]
    [InlineData(1e23, "1.0E23")]
    [InlineData(2e23, "2.0E23")]
    [InlineData(1.5e300, "1.5E300")]
    [InlineData(0.1 + 0.2, "0.30000000000000004")]
    [InlineData(3.077560743296009, "3.077560743296009")]
    [InlineData(double.MaxValue, "1.7976931348623157E308")]
    [InlineData(2.2250738585072014E-308, "2.2250738585072014E-308")]
    [InlineData(0.0, "0.0")]
    [InlineData(-0.0, "-0.0")]
    [InlineData(double.NaN, "NaN")]
    [InlineData(double.PositiveInfinity, "Infinity")]
    [InlineData(double.NegativeInfinity, "-Infinity")]
    public void TestDoubleToString(double value, string expected)
    {
        Assert.Equal(expected, JavaPrimitives.ToString(value));
    }

    /// <summary>When the shortest decimal has one digit, Java lets the two-digit decimals that
    /// round to the value compete and prints the closest (.NET: 5E-324 and 1E-323).</summary>
    [Fact]
    public void TestDoubleToStringPrefersCloserTwoDigitDecimal()
    {
        Assert.Equal("4.9E-324", JavaPrimitives.ToString(double.Epsilon));
        Assert.Equal("9.9E-324", JavaPrimitives.ToString(BitConverter.Int64BitsToDouble(2)));
        Assert.Equal("1.4E-45", JavaPrimitives.ToString(float.Epsilon));
    }

    [Theory]
    [InlineData(1.0f, "1.0")]
    [InlineData(0.001f, "0.001")]
    [InlineData(1e-4f, "1.0E-4")]
    [InlineData(0.1f, "0.1")]
    [InlineData(0.3f, "0.3")]
    [InlineData(9999999.0f, "9999999.0")]
    [InlineData(1e7f, "1.0E7")]
    [InlineData(16777216f, "1.6777216E7")]
    [InlineData(1e10f, "1.0E10")]
    [InlineData(3.0775607f, "3.0775607")]
    [InlineData(float.MaxValue, "3.4028235E38")]
    [InlineData(1.1754944E-38f, "1.1754944E-38")]
    [InlineData(-0.0f, "-0.0")]
    [InlineData(float.NaN, "NaN")]
    [InlineData(float.NegativeInfinity, "-Infinity")]
    public void TestFloatToString(float value, string expected)
    {
        Assert.Equal(expected, JavaPrimitives.ToString(value));
    }

    /// <summary>Java's total order: -0.0 before 0.0 and NaN above positive infinity, unlike
    /// .NET's CompareTo, which puts NaN first and ties the zeros.</summary>
    [Fact]
    public void TestFloatingPointCompare()
    {
        Assert.Equal(-1, JavaPrimitives.Compare(-0.0, 0.0));
        Assert.Equal(1, JavaPrimitives.Compare(double.NaN, double.PositiveInfinity));
        Assert.Equal(0, JavaPrimitives.Compare(double.NaN, double.NaN));
        Assert.Equal(-1, JavaPrimitives.Compare(1.0, 2.0));

        Assert.Equal(-1, JavaPrimitives.Compare(-0.0f, 0.0f));
        Assert.Equal(1, JavaPrimitives.Compare(float.NaN, float.PositiveInfinity));
        Assert.Equal(0, JavaPrimitives.Compare(float.NaN, float.NaN));
        Assert.Equal(1, JavaPrimitives.Compare(2.0f, 1.0f));
    }
}
