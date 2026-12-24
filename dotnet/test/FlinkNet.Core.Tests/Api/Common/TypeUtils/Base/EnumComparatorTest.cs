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
using Xunit;

namespace FlinkNet.Tests.Api.Common.TypeUtils.Base;

/// <summary>Tests for the <see cref="EnumComparator{T}"/> (Java does not test it).</summary>
public class EnumComparatorTest : ComparatorTestBase<EnumComparatorTest.Priority>
{
    protected override TypeComparator<Priority> CreateComparator(bool ascending) =>
        new EnumComparator<Priority>(ascending);

    protected override TypeSerializer<Priority> CreateSerializer() => new EnumSerializer<Priority>();

    protected override Priority[] GetSortedTestData() =>
        [Priority.Lowest, Priority.Low, Priority.Normal, Priority.High, Priority.Highest];

    /// <summary>The hash decides about the partition of a key, so it must not change between
    /// processes, and not when a constant is added.</summary>
    [Fact]
    public void TestHash()
    {
        var comparator = new EnumComparator<Priority>(true);
        Assert.Equal(3, comparator.Hash(Priority.High));
        Assert.Equal(-100, comparator.Hash(Priority.Lowest));
        Assert.Equal(3, new EnumComparator<LongEnum>(true).Hash(LongEnum.Large));
    }

    /// <summary>The normalized key contains the position of the constant, and not its number.</summary>
    [Fact]
    public void TestNormalizedKey()
    {
        Assert.Equal([0x80, 0, 0, 3], GetNormalizedKey(Priority.High, 4));
        Assert.Equal([0x80, 0, 0], GetNormalizedKey(Priority.High, 3));
        Assert.Equal([0x80, 0, 0, 3, 0, 0], GetNormalizedKey(Priority.High, 6));
    }

    [Fact]
    public void TestProperties()
    {
        TypeComparator<Priority> ascending = new EnumComparator<Priority>(true);
        TypeComparator<Priority> descending = new EnumComparator<Priority>(false).Duplicate();

        Assert.True(ascending.SupportsNormalizedKey);
        Assert.Equal(4, ascending.NormalizeKeyLen);
        Assert.True(ascending.IsNormalizedKeyPrefixOnly(3));
        Assert.False(ascending.IsNormalizedKeyPrefixOnly(4));
        Assert.False(ascending.InvertNormalizedKey);
        Assert.True(descending.InvertNormalizedKey);
        Assert.True(ascending.Compare(Priority.Low, Priority.High) < 0);
        Assert.True(descending.Compare(Priority.Low, Priority.High) > 0);
    }

    [Fact]
    public void TestValueWithoutConstant()
    {
        ArgumentException e = Assert.Throws<ArgumentException>(() => GetNormalizedKey((Priority)7, 4));
        Assert.Equal(
            "The value '7' is not a constant of the enum '" + typeof(Priority) + "'.", e.Message);
    }

    // followed by bytes that must not be written
    private static byte[] GetNormalizedKey(Priority value, int numBytes)
    {
        byte[] key = [.. Enumerable.Repeat((byte)0xEE, 16)];
        new EnumComparator<Priority>(true)
            .PutNormalizedKey(value, MemorySegmentFactory.Wrap(key), 0, numBytes);
        Assert.All(key[numBytes..], b => Assert.Equal(0xEE, b));
        return key[..numBytes];
    }

    public enum Priority
    {
        Highest = 100,
        High = 3,
        Normal = 2,
        Low = 1,
        Lowest = -100,
    }

    private enum LongEnum : long
    {
        Large = (1L << 32) + 2,
    }
}
