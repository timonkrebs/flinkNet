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

/// <summary>Tests for the <see cref="FloatValueComparator"/>.</summary>
public class FloatValueComparatorTest : ValueComparatorTestBase<FloatValue>
{
    // the value java.util.Random(874597969123412338L) yields in the Java test
    private static readonly float RndFloat =
        BitConverter.Int32BitsToSingle(1078261441); // 3.0775607

    protected override TypeComparator<FloatValue> CreateComparator(bool ascending) =>
        new FloatValueComparator(ascending);

    protected override TypeSerializer<FloatValue> CreateSerializer() => FloatValueSerializer.Instance;

    protected override FloatValue[] GetSortedTestData() =>
    [
        new(-RndFloat),
        new(-1.0f),
        new(0.0f),
        new(2.0f),
        new(RndFloat),
        new(float.MaxValue),
    ];

    /// <summary>The comparator orders like the value: by the IEEE operators, so -0.0 ties with
    /// 0.0 and NaN with everything, unlike <see cref="FloatComparator"/>. Equality with
    /// the reference is by bits.</summary>
    [Fact]
    public void TestUsesTheOrderAndEqualityOfTheValue()
    {
        var comparator = new FloatValueComparator(true);
        Assert.Equal(0, comparator.Compare(new FloatValue(-0.0f), new FloatValue(0.0f)));
        Assert.Equal(0, comparator.Compare(new FloatValue(float.NaN), new FloatValue(1.0f)));

        comparator.SetReference(new FloatValue(0.0f));
        Assert.False(comparator.EqualToReference(new FloatValue(-0.0f)));
        comparator.SetReference(new FloatValue(float.NaN));
        Assert.True(comparator.EqualToReference(new FloatValue(float.NaN)));
    }

    /// <summary>Using the normalized key of a type that has none fails as in Java, where it is
    /// a ClassCastException.</summary>
    [Fact]
    public void TestHasNoNormalizedKey()
    {
        var comparator = new FloatValueComparator(true);
        MemorySegment segment = MemorySegmentFactory.AllocateUnpooledSegment(8);
        Assert.False(comparator.SupportsNormalizedKey);
        Assert.Throws<InvalidCastException>(() => comparator.NormalizeKeyLen);
        Assert.Throws<InvalidCastException>(() => comparator.IsNormalizedKeyPrefixOnly(1));
        Assert.Throws<InvalidCastException>(
            () => comparator.PutNormalizedKey(new FloatValue(1.0f), segment, 0, 8));
    }
}
