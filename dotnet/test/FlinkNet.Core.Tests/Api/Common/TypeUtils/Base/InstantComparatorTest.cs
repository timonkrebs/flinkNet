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

/// <summary>A test for the <see cref="InstantComparator"/>.</summary>
public class InstantComparatorTest : ComparatorTestBase<DateTimeOffset>
{
    protected override TypeComparator<DateTimeOffset> CreateComparator(bool ascending) =>
        new InstantComparator(ascending);

    protected override TypeSerializer<DateTimeOffset> CreateSerializer() => new InstantSerializer();

    protected override DateTimeOffset[] GetSortedTestData() =>
    [
        DateTimeOffset.MinValue,
        DateTimeOffset.UnixEpoch,
        Parse("1970-01-01T00:00:00.001Z"),
        Parse("1990-10-14T02:42:25.123Z"),
        Parse("1990-10-14T02:42:25.1230001Z"),
        Parse("1990-10-14T02:42:25.1230002Z"),
        // later than the one before, although its time of day is earlier
        Parse("2013-08-12T14:15:59.478Z"),
        Parse("2013-08-12T10:15:59.479-04:00"),
        Parse("2040-05-12T18:00:45.999Z"),
        DateTimeOffset.MaxValue,
    ];

    [Fact]
    public void TestNormalizedKeyProperties() =>
        ComparatorTestUtils.AssertNormalizedKeyProperties(CreateComparator(true), 12);

    /// <summary>The expected values come from Flink's own class.</summary>
    [Theory]
    [InlineData("2026-12-24T10:15:30.1234567Z", -495535562, "00701CF056C8DCC2075BCCBC")]
    [InlineData("1969-12-31T23:59:59.5Z", -269803776, "00701CEFEB9BEBFF1DCD6500")]
    [InlineData("0001-01-01T00:00:00Z", 2006054641, "00701CE17409F50000000000")]
    public void TestHashAndNormalizedKey(string text, int hash, string normalizedKey)
    {
        DateTimeOffset value = Parse(text);

        Assert.Equal(hash, CreateComparator(true).Hash(value));
        Assert.Equal(
            normalizedKey + "0000", ComparatorTestUtils.GetNormalizedKey(CreateComparator(true), value, 14));
        Assert.Equal(
            normalizedKey[..20], ComparatorTestUtils.GetNormalizedKey(CreateComparator(true), value, 10));
        Assert.Equal(
            normalizedKey[..6], ComparatorTestUtils.GetNormalizedKey(CreateComparator(true), value, 3));
    }

    /// <summary>As in .NET, the same point in time is equal, whatever its offset.</summary>
    [Fact]
    public void TestOffsetIsIgnored()
    {
        DateTimeOffset value = Parse("2026-12-24T10:15:30Z");
        DateTimeOffset sameValue = Parse("2026-12-24T11:15:30+01:00");
        TypeComparator<DateTimeOffset> comparator = CreateComparator(true);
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
            ComparatorTestUtils.GetNormalizedKey(comparator, value, 12),
            ComparatorTestUtils.GetNormalizedKey(comparator, sameValue, 12));
    }

    private static DateTimeOffset Parse(string text) =>
        DateTimeOffset.Parse(text, CultureInfo.InvariantCulture);
}
