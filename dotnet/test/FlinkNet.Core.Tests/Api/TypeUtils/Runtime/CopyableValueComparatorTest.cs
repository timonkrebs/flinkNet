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
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Tests.Api.Common.TypeUtils;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>Tests for the <see cref="CopyableValueComparator{T}"/>.</summary>
public class CopyableValueComparatorTest : ValueComparatorTestBase<StringValue>
{
    protected override TypeComparator<StringValue> CreateComparator(bool ascending) =>
        new CopyableValueComparator<StringValue>(ascending);

    protected override TypeSerializer<StringValue> CreateSerializer() =>
        new CopyableValueSerializer<StringValue>();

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

    /// <summary>As in Java, the reference is a new value until one is set.</summary>
    [Fact]
    public void TestInitialReference()
    {
        var comparator = new CopyableValueComparator<IntValue>(true);
        Assert.True(comparator.EqualToReference(new IntValue(0)));
        Assert.False(comparator.EqualToReference(new IntValue(1)));
    }

    [Fact]
    public void TestValueWithoutNormalizedKey() =>
        Assert.False(new CopyableValueComparator<DoubleValue>(true).SupportsNormalizedKey);

    [Fact]
    public void TestDuplicateIsACopyableValueComparator() =>
        Assert.IsType<CopyableValueComparator<StringValue>>(CreateComparator(true).Duplicate());
}
