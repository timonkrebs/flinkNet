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
using FlinkNet.Api.Tuples;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Core.Memory;
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.ComparatorTestUtils;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>Tests for the <see cref="NullAwareComparator{T}"/>. Java has none of its own; see
/// <see cref="RowComparatorTest"/> for the others.</summary>
public class NullAwareComparatorTest
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestCompare(bool ascending)
    {
        var comparator = new NullAwareComparator<int>(new IntComparator(ascending), ascending);
        object?[] sorted = [null, -1, 5];

        for (int i = 0; i < sorted.Length; i++)
        {
            for (int j = 0; j < sorted.Length; j++)
            {
                int expected = ascending ? i.CompareTo(j) : j.CompareTo(i);
                Assert.Equal(expected, comparator.Compare(sorted[i], sorted[j]));

                TypeComparator<object?> other = comparator.Duplicate();
                comparator.SetReference(sorted[i]);
                other.SetReference(sorted[j]);
                Assert.Equal(-expected, comparator.CompareToReference(other));
                Assert.Equal(i == j, comparator.EqualToReference(sorted[j]));
            }
        }
    }

    [Fact]
    public void TestHash()
    {
        var comparator = new NullAwareComparator<int>(new IntComparator(true), true);
        Assert.Equal(0, comparator.Hash(null));
        Assert.Equal(5, comparator.Hash(5));
    }

    [Fact]
    public void TestNormalizedKeys()
    {
        var comparator = new NullAwareComparator<int>(new IntComparator(true), true);
        AssertNormalizedKeyProperties(comparator, length: 5);
        Assert.Equal("0180000005", GetNormalizedKey(comparator, 5, 5));
        Assert.Equal("01", GetNormalizedKey(comparator, 5, 1));
        Assert.Equal("", GetNormalizedKey(comparator, 5, 0));
        Assert.Equal("00", GetNormalizedKey(comparator, null, 1));
        Assert.Equal("00000000000000", GetNormalizedKey(comparator, null, 7));

        var ofString = new NullAwareComparator<string>(new StringComparator(false), false);
        Assert.Equal(int.MaxValue, ofString.NormalizeKeyLen);
        Assert.True(ofString.InvertNormalizedKey);
    }

    [Fact]
    public void TestKeysOfCompositeTypes()
    {
        var tupleComparator = new TupleComparator<Tuple2<int, string>>(
            [0, 1],
            [new IntComparator(true), new StringComparator(true)],
            [IntSerializer.Instance, StringSerializer.Instance]);
        var comparator = new NullAwareComparator<Tuple2<int, string>>(tupleComparator, true);

        object?[] keys = [1, 2, 3, 4];
        Assert.Equal(2, comparator.ExtractKeys(null, keys, 1));
        Assert.Equal([1, null, null, 4], keys);
        Assert.Equal(2, comparator.ExtractKeys(new Tuple2<int, string>(5, "a"), keys, 0));
        Assert.Equal([5, "a", null, 4], keys);

        TypeComparator[] flat = comparator.GetFlatComparators();
        Assert.Equal(2, flat.Length);
        Assert.IsType<NullAwareComparator<int>>(flat[0]);
        Assert.IsType<NullAwareComparator<string>>(flat[1]);
    }

    [Fact]
    public void TestUnsupported()
    {
        var comparator = new NullAwareComparator<int>(new IntComparator(true), true);
        Assert.False(comparator.SupportsSerializationWithKeyNormalization);
        var input = new DataInputDeserializer([0]);
        Assert.Throws<NotSupportedException>(() => comparator.CompareSerialized(input, input));
        Assert.Throws<NotSupportedException>(
            () => comparator.WriteWithKeyNormalization(1, new DataOutputSerializer(8)));
        Assert.Throws<NotSupportedException>(() => comparator.ReadWithKeyDenormalization(1, input));

        Assert.Throws<ArgumentNullException>(() => new NullAwareComparator<int>(null!, true));
    }
}
