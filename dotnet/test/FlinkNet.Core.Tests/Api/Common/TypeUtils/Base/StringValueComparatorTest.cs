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
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Api.Common.TypeUtils.Base;

/// <summary>Tests for the <see cref="StringValueComparator"/>.</summary>
public class StringValueComparatorTest : ValueComparatorTestBase<StringValue>
{
    protected override TypeComparator<StringValue> CreateComparator(bool ascending) =>
        new StringValueComparator(ascending);

    protected override TypeSerializer<StringValue> CreateSerializer() => StringValueSerializer.Instance;

    protected override StringValue[] GetSortedTestData() =>
    [
        new(""),
        new("Lorem Ipsum Dolor Omit Longer"),
        new("aaaa"),
        new("abcd"),
        new("abce"),
        new("abdd"),
        new("accd"),
        new("bbcd"),
    ];

    [Fact]
    public void TestNormalizedKeyLength()
    {
        var comparator = new StringValueComparator(true);
        Assert.True(comparator.SupportsNormalizedKey);
        Assert.Equal(int.MaxValue, comparator.NormalizeKeyLen);
        Assert.True(comparator.IsNormalizedKeyPrefixOnly(1000));
    }
}
