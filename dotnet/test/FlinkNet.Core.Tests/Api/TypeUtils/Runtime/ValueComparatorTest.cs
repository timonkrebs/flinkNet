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
using FlinkNet.Core.Memory;
using FlinkNet.Tests.Api.Common.TypeUtils;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>Tests for the <see cref="ValueComparator{T}"/>.</summary>
public class ValueComparatorTest : ValueComparatorTestBase<StringValue>
{
    protected override TypeComparator<StringValue> CreateComparator(bool ascending) =>
        new ValueComparator<StringValue>(ascending);

    protected override TypeSerializer<StringValue> CreateSerializer() => new ValueSerializer<StringValue>();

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
    public void TestMissingReference()
    {
        var comparator = new ValueComparator<StringValue>(true);
        var withReference = new ValueComparator<StringValue>(true);
        withReference.SetReference(new StringValue("a"));

        Assert.False(comparator.EqualToReference(new StringValue("")));
        Assert.Throws<InvalidOperationException>(() => comparator.CompareToReference(withReference));
        Assert.Throws<InvalidOperationException>(() => withReference.CompareToReference(comparator));
        // null removes the reference
        withReference.SetReference(null!);
        Assert.False(withReference.EqualToReference(new StringValue("a")));
    }

    /// <summary>The length of the key comes from an instance, which does not count as the
    /// reference.</summary>
    [Fact]
    public void TestNormalizedKeyLength()
    {
        var comparator = new ValueComparator<IntValue>(true);
        Assert.True(comparator.SupportsNormalizedKey);
        Assert.Equal(4, comparator.NormalizeKeyLen);
        Assert.True(comparator.IsNormalizedKeyPrefixOnly(3));
        Assert.False(comparator.IsNormalizedKeyPrefixOnly(4));
        Assert.False(comparator.EqualToReference(new IntValue()));
    }

    [Fact]
    public void TestValueWithoutNormalizedKey()
    {
        var comparator = new ValueComparator<ValueID>(true);
        Assert.False(comparator.SupportsNormalizedKey);
        Assert.Throws<InvalidCastException>(() => comparator.NormalizeKeyLen);
        Assert.Throws<InvalidCastException>(
            () => comparator.PutNormalizedKey(
                new ValueID(1, 2), MemorySegmentFactory.AllocateUnpooledSegment(16), 0, 8));
    }

    /// <summary>A subclass inherits the order and the normalized key of its base class.</summary>
    [Fact]
    public void TestSubclassOfANormalizableValue()
    {
        var comparator = new ValueComparator<NamedIntValue>(true);
        var one = new NamedIntValue();
        one.SetValue(1);
        var two = new NamedIntValue();
        two.SetValue(2);

        Assert.True(comparator.Compare(one, two) < 0);
        comparator.SetReference(one);
        Assert.True(comparator.EqualToReference(one));
        Assert.False(comparator.EqualToReference(two));

        Assert.True(comparator.SupportsNormalizedKey);
        Assert.Equal(4, comparator.NormalizeKeyLen);
        MemorySegment key = MemorySegmentFactory.AllocateUnpooledSegment(4);
        comparator.PutNormalizedKey(two, key, 0, 4);
        Assert.Equal(unchecked((int)0x80000002), key.GetIntBigEndian(0));
    }

    private sealed class NamedIntValue : IntValue
    {
    }
}
