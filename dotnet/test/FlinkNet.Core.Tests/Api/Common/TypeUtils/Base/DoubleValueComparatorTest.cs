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
using FlinkNet.Core.Memory;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Api.Common.TypeUtils.Base;

/// <summary>Tests for the <see cref="DoubleValueComparator"/>.</summary>
public class DoubleValueComparatorTest : ValueComparatorTestBase<DoubleValue>
{
    // the value java.util.Random(874597969123412338L) yields in the Java test
    private static readonly double RndDouble =
        BitConverter.Int64BitsToDouble(4614112469508376394L); // 3.077560743296009

    protected override TypeComparator<DoubleValue> CreateComparator(bool ascending) =>
        new DoubleValueComparator(ascending);

    protected override TypeSerializer<DoubleValue> CreateSerializer() => DoubleValueSerializer.Instance;

    protected override DoubleValue[] GetSortedTestData() =>
    [
        new(-RndDouble),
        new(-1.0),
        new(0.0),
        new(2.0),
        new(RndDouble),
        new(double.MaxValue),
    ];

    /// <summary>The comparator orders like the value: by the IEEE operators, so -0.0 ties with
    /// 0.0 and NaN with everything, unlike <see cref="DoubleComparator"/>. Equality with
    /// the reference is by bits.</summary>
    [Fact]
    public void TestUsesTheOrderAndEqualityOfTheValue()
    {
        var comparator = new DoubleValueComparator(true);
        Assert.Equal(0, comparator.Compare(new DoubleValue(-0.0), new DoubleValue(0.0)));
        Assert.Equal(0, comparator.Compare(new DoubleValue(double.NaN), new DoubleValue(1.0)));

        comparator.SetReference(new DoubleValue(0.0));
        Assert.False(comparator.EqualToReference(new DoubleValue(-0.0)));
        comparator.SetReference(new DoubleValue(double.NaN));
        Assert.True(comparator.EqualToReference(new DoubleValue(double.NaN)));
    }

    /// <summary>Using the normalized key of a type that has none fails as in Java, where it is
    /// a ClassCastException.</summary>
    [Fact]
    public void TestHasNoNormalizedKey()
    {
        var comparator = new DoubleValueComparator(true);
        MemorySegment segment = MemorySegmentFactory.AllocateUnpooledSegment(8);
        Assert.False(comparator.SupportsNormalizedKey);
        Assert.Throws<InvalidCastException>(() => comparator.NormalizeKeyLen);
        Assert.Throws<InvalidCastException>(() => comparator.IsNormalizedKeyPrefixOnly(1));
        Assert.Throws<InvalidCastException>(
            () => comparator.PutNormalizedKey(new DoubleValue(1.0), segment, 0, 8));
    }
}
