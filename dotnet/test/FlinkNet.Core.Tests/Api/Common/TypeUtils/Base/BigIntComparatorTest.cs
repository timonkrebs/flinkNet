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
using System.Numerics;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using Xunit;

namespace FlinkNet.Tests.Api.Common.TypeUtils.Base;

/// <summary>Tests for the <see cref="BigIntComparator"/>.</summary>
public class BigIntComparatorTest : ComparatorTestBase<BigInteger>
{
    protected override TypeComparator<BigInteger> CreateComparator(bool ascending) =>
        new BigIntComparator(ascending);

    protected override TypeSerializer<BigInteger> CreateSerializer() => new BigIntSerializer();

    protected override BigInteger[] GetSortedTestData() =>
    [
        Parse("-8745979691234123413478523984729447"),
        -10000,
        -1,
        0,
        1,
        10,
        127,
        128,
        129,
        130,
        0b10000000_00000000_00000000_00000000L,
        0b10000000_00000000_00000000_00000001L,
        0b10000000_00000000_10000000_00000000L,
        Parse("8745979691234123413478523984729447"),
    ];

    [Fact]
    public void TestNormalizedKeyProperties() =>
        ComparatorTestUtils.AssertNormalizedKeyProperties(
            CreateComparator(true), int.MaxValue, isPrefixOnly: true);

    /// <summary>The hash decides the partition of a key, so it must be Java's
    /// <c>BigInteger.hashCode</c>. The expected values come from Flink's own class.</summary>
    [Theory]
    [InlineData("0", 0, "800000000000000000000000")]
    [InlineData("-1", -1, "7FFFFFFF0000000000000000")]
    [InlineData("255", 255, "80000008FF00000000000000")]
    [InlineData("-4294967296", -31, "7FFFFFDF0000000000000000")]
    [InlineData("9223372036854775808", -2147483648, "800000408000000000000000")]
    [InlineData("1267650600228229401496703217721", 489001, "800000658000000000000000")]
    [InlineData("-1267650600228229401496703217721", -489001, "7FFFFF9A7FFFFFFFFFFFFFFF")]
    public void TestHashAndNormalizedKey(string number, int hash, string normalizedKey)
    {
        BigInteger value = Parse(number);
        TypeComparator<BigInteger> comparator = CreateComparator(true);

        Assert.Equal(hash, comparator.Hash(value));
        Assert.Equal(normalizedKey, ComparatorTestUtils.GetNormalizedKey(comparator, value, 12));
        Assert.Equal(normalizedKey[..6], ComparatorTestUtils.GetNormalizedKey(comparator, value, 3));
    }

    private static BigInteger Parse(string number) => BigInteger.Parse(number, CultureInfo.InvariantCulture);
}
