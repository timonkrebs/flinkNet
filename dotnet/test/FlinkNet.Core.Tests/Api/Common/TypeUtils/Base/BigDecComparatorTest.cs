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
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Core.Memory;
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.SerializerTestUtils;

namespace FlinkNet.Tests.Api.Common.TypeUtils.Base;

/// <summary>Tests for the <see cref="BigDecComparator"/>.</summary>
public class BigDecComparatorTest : ComparatorTestBase<decimal>
{
    protected override TypeComparator<decimal> CreateComparator(bool ascending) =>
        new BigDecComparator(ascending);

    protected override TypeSerializer<decimal> CreateSerializer() => new BigDecSerializer();

    // the largest numbers of the Java test do not fit into a decimal
    protected override decimal[] GetSortedTestData() =>
    [
        decimal.MinValue,
        -12.5E27m,
        -12E27m,
        -10000,
        -1.1m,
        -1,
        -0.44m,
        decimal.Zero,
        0.000000000000000000000000001m,
        0.0000001m,
        0.1234123413478523984729447m,
        1,
        1.1m,
        10,
        10000,
        12E27m,
        12.5E27m,
        decimal.MaxValue,
    ];

    [Fact]
    public void TestNormalizedKeyProperties() =>
        ComparatorTestUtils.AssertNormalizedKeyProperties(CreateComparator(true), 5, isPrefixOnly: true);

    /// <summary>The expected values come from Flink's own class.</summary>
    [Theory]
    [InlineData("0", 0, "0400000000")]
    [InlineData("1.5", 466, "087FFFFFFF")]
    [InlineData("-1.5", -464, "00FFFFFFFE")]
    [InlineData("100", 3100, "0880000001")]
    [InlineData("4294967296.1", 9642, "0880000008")]
    [InlineData("18446744073709551616", 29791, "0880000012")]
    [InlineData("79228162514264337593543950335", -30783, "088000001B")]
    [InlineData("-7922816251426433759354.3950335", 30790, "00FFFFFFE9")]
    public void TestHashAndNormalizedKey(string number, int hash, string normalizedKey)
    {
        decimal value = decimal.Parse(number, CultureInfo.InvariantCulture);

        Assert.Equal(hash, CreateComparator(true).Hash(value));
        Assert.Equal(
            normalizedKey + "0000", ComparatorTestUtils.GetNormalizedKey(CreateComparator(true), value, 7));
        Assert.Equal(
            normalizedKey[..4], ComparatorTestUtils.GetNormalizedKey(CreateComparator(true), value, 2));
    }

    /// <summary>In Java, these are different keys.</summary>
    [Theory]
    [InlineData("1.5", "1.50")]
    [InlineData("-100", "-100.000")]
    [InlineData("0", "0.00")]
    [InlineData("0", "-0.0")]
    [InlineData("7.9228162514264337593543950", "7.9228162514264337593543950000")]
    public void TestTrailingZeros(string first, string second)
    {
        decimal value = decimal.Parse(first, CultureInfo.InvariantCulture);
        decimal sameValue = decimal.Parse(second, CultureInfo.InvariantCulture);
        TypeComparator<decimal> comparator = CreateComparator(true);
        comparator.SetReference(value);

        Assert.True(comparator.EqualToReference(sameValue));
        Assert.Equal(0, comparator.Compare(value, sameValue));
        Assert.Equal(
            0,
            comparator.CompareSerialized(
                new DataInputDeserializer(Write(CreateSerializer(), value)),
                new DataInputDeserializer(Write(CreateSerializer(), sameValue))));
        Assert.Equal(comparator.Hash(value), comparator.Hash(sameValue));
        Assert.Equal(
            ComparatorTestUtils.GetNormalizedKey(comparator, value, 5),
            ComparatorTestUtils.GetNormalizedKey(comparator, sameValue, 5));
    }

    /// <summary>The normalized key only depends on the position of the first digit.</summary>
    [Fact]
    public void TestNormalizedKeysOfPowersOfTen()
    {
        TypeComparator<decimal> comparator = CreateComparator(true);
        decimal power = 1e-28m;
        for (int exponent = -28; exponent <= 28; exponent++)
        {
            // that of 1 is 087FFFFFFF
            string normalizedKey = (0x087FFFFFFFL + exponent).ToString("X10");
            Assert.Equal(normalizedKey, ComparatorTestUtils.GetNormalizedKey(comparator, power, 5));
            Assert.Equal(normalizedKey, ComparatorTestUtils.GetNormalizedKey(comparator, 7 * power, 5));
            if (exponent < 28)
            {
                power *= 10;
                // 9.99... with as many digits as possible
                decimal smaller = power - Math.Max(power * 1e-27m, 1e-28m);
                Assert.True(smaller < power);
                Assert.Equal(normalizedKey, ComparatorTestUtils.GetNormalizedKey(comparator, smaller, 5));
            }
        }
    }
}
