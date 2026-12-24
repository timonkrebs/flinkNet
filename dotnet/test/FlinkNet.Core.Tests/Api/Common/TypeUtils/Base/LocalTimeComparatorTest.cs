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
using Xunit;

namespace FlinkNet.Tests.Api.Common.TypeUtils.Base;

/// <summary>Tests for the <see cref="LocalTimeComparator"/>.</summary>
public class LocalTimeComparatorTest : ComparatorTestBase<TimeOnly>
{
    protected override TypeComparator<TimeOnly> CreateComparator(bool ascending) =>
        new LocalTimeComparator(ascending);

    protected override TypeSerializer<TimeOnly> CreateSerializer() => new LocalTimeSerializer();

    protected override TimeOnly[] GetSortedTestData() =>
    [
        TimeOnly.MinValue,
        new(2, 42, 25),
        new(14, 15, 59),
        new(18, 0, 45),
        Parse("18:00:45.0000001"),
        Parse("18:00:45.9999999"),
        new(18, 0, 46),
        new(18, 1, 0),
        TimeOnly.MaxValue,
    ];

    [Fact]
    public void TestNormalizedKeyProperties() =>
        ComparatorTestUtils.AssertNormalizedKeyProperties(CreateComparator(true), 7);

    /// <summary>The expected values come from Flink's own class.</summary>
    [Theory]
    [InlineData("10:15:30.1234567", 1994637610, "0A0F1E875BCCBC")]
    [InlineData("23:59:59.9999999", -1857113848, "173B3BBB9AC99C")]
    [InlineData("00:00", 0, "00000080000000")]
    public void TestHashAndNormalizedKey(string text, int hash, string normalizedKey)
    {
        TimeOnly value = Parse(text);

        Assert.Equal(hash, CreateComparator(true).Hash(value));
        Assert.Equal(
            normalizedKey + "0000", ComparatorTestUtils.GetNormalizedKey(CreateComparator(true), value, 9));
    }

    private static TimeOnly Parse(string text) =>
        TimeOnly.Parse(text, CultureInfo.InvariantCulture);
}
