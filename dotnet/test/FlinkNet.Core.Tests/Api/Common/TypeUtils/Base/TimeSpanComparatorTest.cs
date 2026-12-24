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

using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using Xunit;

namespace FlinkNet.Tests.Api.Common.TypeUtils.Base;

/// <summary>Tests for the <see cref="TimeSpanComparator"/>.</summary>
public class TimeSpanComparatorTest : ComparatorTestBase<TimeSpan>
{
    protected override TypeComparator<TimeSpan> CreateComparator(bool ascending) =>
        new TimeSpanComparator(ascending);

    protected override TypeSerializer<TimeSpan> CreateSerializer() => new TimeSpanSerializer();

    protected override TimeSpan[] GetSortedTestData() =>
    [
        TimeSpan.MinValue,
        TimeSpan.FromDays(-10),
        new(-1),
        TimeSpan.Zero,
        new(1),
        TimeSpan.FromMilliseconds(1.5),
        TimeSpan.FromDays(10),
        TimeSpan.MaxValue,
    ];

    [Fact]
    public void TestNormalizedKeyProperties() =>
        ComparatorTestUtils.AssertNormalizedKeyProperties(CreateComparator(true), 8);

    /// <summary>The hash is that of Java's <c>Duration</c>.</summary>
    [Theory]
    [InlineData(0L, 0)]
    [InlineData(15_000_000L, -269803775)]
    [InlineData(-15_000_000L, -269803775)]
    [InlineData(-8_640_000_000_000L, 863999)]
    [InlineData(-1L, -539612652)]
    [InlineData(long.MinValue, -207189709)]
    public void TestHash(long ticks, int hash) =>
        Assert.Equal(hash, CreateComparator(true).Hash(new TimeSpan(ticks)));
}
