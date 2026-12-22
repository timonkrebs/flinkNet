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

/// <summary>Tests for the <see cref="ByteValueComparator"/>.</summary>
public class ByteValueComparatorTest : ValueComparatorTestBase<ByteValue>
{
    // the value java.util.Random(874597969123412338L) yields in the Java test
    private const sbyte RndByte = 55;

    protected override TypeComparator<ByteValue> CreateComparator(bool ascending) =>
        new ByteValueComparator(ascending);

    protected override TypeSerializer<ByteValue> CreateSerializer() => ByteValueSerializer.Instance;

    protected override ByteValue[] GetSortedTestData() =>
    [
        new(sbyte.MinValue),
        new(-RndByte),
        new(-1),
        new(0),
        new(1),
        new(2),
        new(RndByte),
        new(sbyte.MaxValue),
    ];

    [Fact]
    public void TestNormalizedKeyLength()
    {
        var comparator = new ByteValueComparator(true);
        Assert.True(comparator.SupportsNormalizedKey);
        Assert.Equal(1, comparator.NormalizeKeyLen);
        Assert.True(comparator.IsNormalizedKeyPrefixOnly(0));
        Assert.False(comparator.IsNormalizedKeyPrefixOnly(1));
    }
}
