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

/// <summary>Tests for <see cref="KeyGroupRangeOffsets"/>.</summary>
public class KeyGroupRangeOffsetTest
{
    [Fact]
    public void TestKeyGroupIntersection()
    {
        long[] offsets = CreateOffsets(9);
        const int startKeyGroup = 2;
        var keyGroupRangeOffsets = new KeyGroupRangeOffsets(KeyGroupRange.Of(startKeyGroup, 10), offsets);
        KeyGroupRangeOffsets intersection = keyGroupRangeOffsets.GetIntersection(KeyGroupRange.Of(3, 7));
        AssertEqual(
            new KeyGroupRangeOffsets(
                KeyGroupRange.Of(3, 7), offsets[(3 - startKeyGroup)..(8 - startKeyGroup)]),
            intersection);
        AssertEqual(
            keyGroupRangeOffsets, keyGroupRangeOffsets.GetIntersection(keyGroupRangeOffsets.KeyGroupRange));

        intersection = keyGroupRangeOffsets.GetIntersection(KeyGroupRange.Of(11, 13));
        Assert.True(KeyGroupRange.EmptyKeyGroupRange.Equals(intersection.KeyGroupRange));
        Assert.Empty(intersection);

        intersection = keyGroupRangeOffsets.GetIntersection(KeyGroupRange.Of(5, 13));
        AssertEqual(
            new KeyGroupRangeOffsets(
                KeyGroupRange.Of(5, 10), offsets[(5 - startKeyGroup)..(11 - startKeyGroup)]),
            intersection);

        intersection = keyGroupRangeOffsets.GetIntersection(KeyGroupRange.Of(0, 2));
        AssertEqual(
            new KeyGroupRangeOffsets(
                KeyGroupRange.Of(2, 2), offsets[(2 - startKeyGroup)..(3 - startKeyGroup)]),
            intersection);
    }

    [Theory]
    [InlineData(0, 0)]
    [InlineData(0, 1)]
    [InlineData(1, 2)]
    [InlineData(42, 42)]
    [InlineData(3, 7)]
    [InlineData(0, short.MaxValue)]
    [InlineData(short.MaxValue - 1, short.MaxValue)]
    public void TestKeyGroupRangeOffsetsBasics(int startKeyGroup, int endKeyGroup)
    {
        long[] offsets = CreateOffsets(endKeyGroup - startKeyGroup + 1);
        var keyGroupRange = new KeyGroupRangeOffsets(startKeyGroup, endKeyGroup, offsets);
        AssertEqual(
            keyGroupRange, new KeyGroupRangeOffsets(KeyGroupRange.Of(startKeyGroup, endKeyGroup), offsets));

        Assert.Equal(startKeyGroup, keyGroupRange.KeyGroupRange.StartKeyGroup);
        Assert.Equal(endKeyGroup, keyGroupRange.KeyGroupRange.EndKeyGroup);
        Assert.Equal(
            offsets.Select((offset, i) => (startKeyGroup + i, offset)),
            keyGroupRange);
        Assert.Equal(offsets, keyGroupRange.KeyGroupRange.Select(keyGroupRange.GetKeyGroupOffset));

        int newOffset = 42;
        foreach (int i in keyGroupRange.KeyGroupRange)
        {
            keyGroupRange.SetKeyGroupOffset(i, newOffset);
            ++newOffset;
        }
        Assert.Equal(
            Enumerable.Range(42, offsets.Length).Select(offset => (long)offset),
            keyGroupRange.KeyGroupRange.Select(keyGroupRange.GetKeyGroupOffset));
    }

    [Fact]
    public void TestWithoutGivenOffsets()
    {
        var noGivenOffsets = new KeyGroupRangeOffsets(3, 7);
        Assert.Equal(new long[5], noGivenOffsets.Select(entry => entry.Offset));
        for (int i = 3; i <= 7; ++i)
        {
            noGivenOffsets.SetKeyGroupOffset(i, i + 1);
        }
        for (int i = 3; i <= 7; ++i)
        {
            Assert.Equal(i + 1, noGivenOffsets.GetKeyGroupOffset(i));
        }
    }

    /// <summary>Not in Java, except for the first line.</summary>
    [Fact]
    public void TestInvalidArguments()
    {
        Assert.ThrowsAny<ArgumentException>(() => new KeyGroupRangeOffsets(-3, 2, new long[6]));
        Assert.ThrowsAny<ArgumentException>(() => new KeyGroupRangeOffsets(3, 4, new long[3]));

        var offsets = new KeyGroupRangeOffsets(3, 4);
        ArgumentException e = Assert.Throws<ArgumentException>(() => offsets.GetKeyGroupOffset(5));
        Assert.StartsWith(
            "Key group 5 is not in KeyGroupRange{startKeyGroup=3, endKeyGroup=4}. Unless you're directly "
                + "using low level state access APIs, this is most likely caused by a key that has changed",
            e.Message);
        Assert.Throws<ArgumentException>(() => offsets.GetKeyGroupOffset(2));
        Assert.Throws<ArgumentException>(() => offsets.SetKeyGroupOffset(5, 1));
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestToString()
    {
        var offsets = new KeyGroupRangeOffsets(3, 4, [10, 20]);
        Assert.Equal(
            "KeyGroupRangeOffsets{keyGroupRange=KeyGroupRange{startKeyGroup=3, endKeyGroup=4}, "
                + "offsets=[10, 20]}",
            offsets.ToString());
        Assert.Equal(
            "KeyGroupRangeOffsets{keyGroupRange=KeyGroupRange{startKeyGroup=0, endKeyGroup=10}}",
            new KeyGroupRangeOffsets(0, 10).ToString());
        Assert.False(offsets.Equals(new KeyGroupRangeOffsets(3, 4, [10, 21])));
        Assert.False(offsets.Equals(new KeyGroupRangeOffsets(4, 5, [10, 20])));
    }

    private static long[] CreateOffsets(int length) =>
        Enumerable.Range(0, length).Select(i => (long)i).ToArray();

    // Assert.Equal would only compare the entries
    private static void AssertEqual(KeyGroupRangeOffsets expected, KeyGroupRangeOffsets actual)
    {
        Assert.True(expected.Equals(actual), $"{expected} instead of {actual}");
        Assert.Equal(expected.GetHashCode(), actual.GetHashCode());
    }
}
