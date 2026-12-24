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

/// <summary>Tests for the <see cref="LocalDateTimeComparator"/>.</summary>
public class LocalDateTimeComparatorTest : ComparatorTestBase<DateTime>
{
    protected override TypeComparator<DateTime> CreateComparator(bool ascending) =>
        new LocalDateTimeComparator(ascending);

    protected override TypeSerializer<DateTime> CreateSerializer() => new LocalDateTimeSerializer();

    protected override DateTime[] GetSortedTestData() =>
    [
        DateTime.MinValue,
        new(1970, 1, 1, 0, 0, 0),
        new(1990, 10, 14, 2, 42, 25, 123),
        new DateTime(1990, 10, 14, 2, 42, 25, 123).AddTicks(1),
        new DateTime(1990, 10, 14, 2, 42, 25, 123).AddTicks(2),
        new(2013, 8, 12, 14, 15, 59, 478),
        new(2013, 8, 12, 14, 15, 59, 479),
        new(2040, 5, 12, 18, 0, 45, 999),
        DateTime.MaxValue,
    ];

    [Fact]
    public void TestNormalizedKeyProperties() =>
        ComparatorTestUtils.AssertNormalizedKeyProperties(CreateComparator(true), 13);

    /// <summary>The expected values come from Flink's own class.</summary>
    [Theory]
    [InlineData("2026-12-24T10:15:30.1234567", 1994166834, "800007EA0C180A0F1E875BCCBC")]
    [InlineData("9999-12-31T23:59:59.9999999", -1871255017, "8000270F0C1F173B3BBB9AC99C")]
    public void TestHashAndNormalizedKey(string text, int hash, string normalizedKey)
    {
        DateTime value = DateTime.Parse(text, CultureInfo.InvariantCulture);

        Assert.Equal(hash, CreateComparator(true).Hash(value));
        Assert.Equal(
            normalizedKey + "0000", ComparatorTestUtils.GetNormalizedKey(CreateComparator(true), value, 15));
        Assert.Equal(
            normalizedKey[..10], ComparatorTestUtils.GetNormalizedKey(CreateComparator(true), value, 5));
        Assert.Equal(
            normalizedKey[..16], ComparatorTestUtils.GetNormalizedKey(CreateComparator(true), value, 8));
    }

    /// <summary>As in .NET, a UTC time is equal to the same time of another kind.</summary>
    [Fact]
    public void TestKindIsIgnored()
    {
        var value = new DateTime(2026, 12, 24, 10, 15, 30, DateTimeKind.Utc);
        var sameValue = new DateTime(2026, 12, 24, 10, 15, 30, DateTimeKind.Local);
        TypeComparator<DateTime> comparator = CreateComparator(true);
        comparator.SetReference(value);

        Assert.True(comparator.EqualToReference(sameValue));
        Assert.Equal(0, comparator.Compare(value, sameValue));
        Assert.Equal(
            0,
            comparator.CompareSerialized(
                new DataInputDeserializer(Write(CreateSerializer(), value)),
                new DataInputDeserializer(Write(CreateSerializer(), sameValue))));
        Assert.Equal(comparator.Hash(value), comparator.Hash(sameValue));
    }
}
