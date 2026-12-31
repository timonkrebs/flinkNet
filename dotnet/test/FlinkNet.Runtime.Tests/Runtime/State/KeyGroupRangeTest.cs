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

using FlinkNet.Runtime.State;
using Xunit;

namespace FlinkNet.Tests.Runtime.State;

/// <summary>Tests for <see cref="KeyGroupRange"/>.</summary>
public class KeyGroupRangeTest
{
    [Fact]
    public void TestKeyGroupIntersection()
    {
        KeyGroupRange keyGroupRange1 = KeyGroupRange.Of(0, 10);
        KeyGroupRange keyGroupRange2 = KeyGroupRange.Of(3, 7);
        KeyGroupRange intersection = keyGroupRange1.GetIntersection(keyGroupRange2);
        Assert.Equal(3, intersection.StartKeyGroup);
        Assert.Equal(7, intersection.EndKeyGroup);
        AssertEqual(intersection, keyGroupRange2.GetIntersection(keyGroupRange1));

        AssertEqual(keyGroupRange1, keyGroupRange1.GetIntersection(keyGroupRange1));

        keyGroupRange1 = KeyGroupRange.Of(0, 5);
        keyGroupRange2 = KeyGroupRange.Of(6, 10);
        intersection = keyGroupRange1.GetIntersection(keyGroupRange2);
        AssertEqual(KeyGroupRange.EmptyKeyGroupRange, intersection);
        AssertEqual(intersection, keyGroupRange2.GetIntersection(keyGroupRange1));

        keyGroupRange1 = KeyGroupRange.Of(0, 10);
        keyGroupRange2 = KeyGroupRange.Of(5, 20);
        intersection = keyGroupRange1.GetIntersection(keyGroupRange2);
        Assert.Equal(5, intersection.StartKeyGroup);
        Assert.Equal(10, intersection.EndKeyGroup);
        AssertEqual(intersection, keyGroupRange2.GetIntersection(keyGroupRange1));

        keyGroupRange1 = KeyGroupRange.Of(3, 12);
        keyGroupRange2 = KeyGroupRange.Of(0, 10);
        intersection = keyGroupRange1.GetIntersection(keyGroupRange2);
        Assert.Equal(3, intersection.StartKeyGroup);
        Assert.Equal(10, intersection.EndKeyGroup);
        AssertEqual(intersection, keyGroupRange2.GetIntersection(keyGroupRange1));
    }

    [Theory]
    [InlineData(0, 0)]
    [InlineData(0, 1)]
    [InlineData(1, 2)]
    [InlineData(42, 42)]
    [InlineData(3, 7)]
    [InlineData(0, short.MaxValue)]
    [InlineData(short.MaxValue - 1, short.MaxValue)]
    public void TestKeyGroupRangeBasics(int startKeyGroup, int endKeyGroup)
    {
        KeyGroupRange keyGroupRange = KeyGroupRange.Of(startKeyGroup, endKeyGroup);
        Assert.Equal(endKeyGroup - startKeyGroup + 1, keyGroupRange.NumberOfKeyGroups);
        Assert.Equal(startKeyGroup, keyGroupRange.StartKeyGroup);
        Assert.Equal(endKeyGroup, keyGroupRange.EndKeyGroup);

        int c = startKeyGroup;
        foreach (int i in keyGroupRange)
        {
            if (i != c || !keyGroupRange.Contains(i) || keyGroupRange.GetKeyGroupId(i - startKeyGroup) != i)
            {
                Assert.Fail($"Wrong key group {i} instead of {c}");
            }
            ++c;
        }
        Assert.Equal(endKeyGroup + 1, c);
        Assert.False(keyGroupRange.Contains(startKeyGroup - 1));
        Assert.False(keyGroupRange.Contains(endKeyGroup + 1));
    }

    /// <summary>Java allows the index 2 in a range of two key groups.</summary>
    [Fact]
    public void TestInvalidArguments()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => KeyGroupRange.Of(-3, 2));
        Assert.Throws<ArgumentOutOfRangeException>(() => new KeyGroupRange(3, 2));
        Assert.Throws<ArgumentException>(() => new KeyGroupRange(0, int.MaxValue));
        Assert.Throws<ArgumentOutOfRangeException>(() => KeyGroupRange.Of(3, 4).GetKeyGroupId(-1));
        Assert.Throws<ArgumentOutOfRangeException>(() => KeyGroupRange.Of(3, 4).GetKeyGroupId(2));
        Assert.Throws<ArgumentOutOfRangeException>(() => KeyGroupRange.EmptyKeyGroupRange.GetKeyGroupId(0));
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestEmptyRange()
    {
        Assert.Same(KeyGroupRange.EmptyKeyGroupRange, KeyGroupRange.Of(3, 2));
        Assert.Equal(0, KeyGroupRange.EmptyKeyGroupRange.NumberOfKeyGroups);
        Assert.Empty(KeyGroupRange.EmptyKeyGroupRange);
        Assert.Equal(0, KeyGroupRange.EmptyKeyGroupRange.StartKeyGroup);
        Assert.Equal(-1, KeyGroupRange.EmptyKeyGroupRange.EndKeyGroup);
        Assert.False(KeyGroupRange.EmptyKeyGroupRange.Contains(0));
        Assert.False(KeyGroupRange.EmptyKeyGroupRange.Contains(-1));
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestToString()
    {
        Assert.Equal("KeyGroupRange{startKeyGroup=3, endKeyGroup=7}", KeyGroupRange.Of(3, 7).ToString());
        Assert.Equal("[3, 7]", KeyGroupRange.Of(3, 7).PrettyPrintInterval());
        Assert.NotEqual(KeyGroupRange.Of(3, 7), KeyGroupRange.Of(3, 8));
        Assert.NotEqual(KeyGroupRange.Of(3, 7), KeyGroupRange.Of(4, 7));
    }

    // Assert.Equal would compare the key groups, not the ranges
    private static void AssertEqual(KeyGroupRange expected, KeyGroupRange actual)
    {
        Assert.True(expected.Equals(actual), $"{expected} instead of {actual}");
        Assert.Equal(expected.GetHashCode(), actual.GetHashCode());
    }
}
