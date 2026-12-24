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

/// <summary>Tests for the <see cref="LocalDateComparator"/>.</summary>
public class LocalDateComparatorTest : ComparatorTestBase<DateOnly>
{
    protected override TypeComparator<DateOnly> CreateComparator(bool ascending) =>
        new LocalDateComparator(ascending);

    protected override TypeSerializer<DateOnly> CreateSerializer() => new LocalDateSerializer();

    protected override DateOnly[] GetSortedTestData() =>
    [
        DateOnly.MinValue,
        new(1970, 1, 1),
        new(1990, 10, 14),
        new(2013, 8, 12),
        new(2013, 8, 13),
        new(2013, 9, 1),
        new(2040, 5, 12),
        DateOnly.MaxValue,
    ];

    [Fact]
    public void TestNormalizedKeyProperties() =>
        ComparatorTestUtils.AssertNormalizedKeyProperties(CreateComparator(true), 6);

    /// <summary>The expected values come from Flink's own class.</summary>
    [Theory]
    [InlineData("2026-12-24", 4150040, "800007EA0C18")]
    [InlineData("0001-01-01", 2113, "800000010101")]
    [InlineData("9999-12-31", 20470559, "8000270F0C1F")]
    public void TestHashAndNormalizedKey(string text, int hash, string normalizedKey)
    {
        DateOnly value = DateOnly.Parse(text, CultureInfo.InvariantCulture);

        Assert.Equal(hash, CreateComparator(true).Hash(value));
        Assert.Equal(
            normalizedKey + "0000", ComparatorTestUtils.GetNormalizedKey(CreateComparator(true), value, 8));
    }
}
