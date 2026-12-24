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

/// <summary>Tests for the <see cref="GuidComparator"/>.</summary>
public class GuidComparatorTest : ComparatorTestBase<Guid>
{
    protected override TypeComparator<Guid> CreateComparator(bool ascending) => new GuidComparator(ascending);

    protected override TypeSerializer<Guid> CreateSerializer() => new GuidSerializer();

    protected override Guid[] GetSortedTestData() =>
    [
        Guid.Empty,
        Guid.Parse("00112233-4455-6677-0099-aabbccddeeff"),
        Guid.Parse("00112233-4455-6677-8899-aabbccddeeff"),
        Guid.Parse("00112233-4455-6677-8899-aabbccddef00"),
        Guid.Parse("00112233-4455-6677-9000-000000000000"),
        Guid.Parse("00112233-4455-8000-0000-000000000000"),
        Guid.Parse("7fffffff-4455-8000-0000-000000000000"),
        Guid.Parse("f81d4fae-7dec-11d0-a765-00a0c91e6bf6"),
        Guid.Parse("ffffffff-ffff-ffff-ffff-ffffffffffff"),
    ];

    [Fact]
    public void TestNormalizedKeyProperties() =>
        ComparatorTestUtils.AssertNormalizedKeyProperties(CreateComparator(true), 16);

    /// <summary>The hash is that of Java's <c>UUID</c>.</summary>
    [Fact]
    public void TestHashAndNormalizedKey()
    {
        Guid value = Guid.Parse("f81d4fae-7dec-11d0-a765-00a0c91e6bf6");

        Assert.Equal(-343263960, CreateComparator(true).Hash(value));
        Assert.Equal(
            "F81D4FAE7DEC11D0A76500A0C91E6BF60000",
            ComparatorTestUtils.GetNormalizedKey(CreateComparator(true), value, 18));
        Assert.Equal(
            "F81D4FAE7DEC11D0A765", ComparatorTestUtils.GetNormalizedKey(CreateComparator(true), value, 10));
        Assert.Equal("F81D", ComparatorTestUtils.GetNormalizedKey(CreateComparator(true), value, 2));
    }
}
