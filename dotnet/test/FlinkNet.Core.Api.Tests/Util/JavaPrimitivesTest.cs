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
