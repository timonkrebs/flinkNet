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

using System.Collections;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Util;

/// <summary>Tests for the <see cref="NumberSequenceIterator"/>.</summary>
public class NumberSequenceIteratorTest
{
    [Fact]
    public void TestSplitRegular()
    {
        TestSplitting(new NumberSequenceIterator(0, 10), 2);
        TestSplitting(new NumberSequenceIterator(100, 100000), 7);
        TestSplitting(new NumberSequenceIterator(-100, 0), 5);
        TestSplitting(new NumberSequenceIterator(-100, 100), 3);
    }

    [Fact]
    public void TestSplittingLargeRangesBy2()
    {
        TestSplitting(new NumberSequenceIterator(0, long.MaxValue), 2);
        TestSplitting(new NumberSequenceIterator(-1000000000L, long.MaxValue), 2);
        TestSplitting(new NumberSequenceIterator(long.MinValue, long.MaxValue), 2);
    }

    [Fact]
    public void TestSplittingTooSmallRanges()
    {
        TestSplitting(new NumberSequenceIterator(0, 0), 2);
        TestSplitting(new NumberSequenceIterator(-5, -5), 2);
        TestSplitting(new NumberSequenceIterator(-5, -4), 3);
        TestSplitting(new NumberSequenceIterator(10, 15), 10);
    }

    private static void TestSplitting(NumberSequenceIterator iter, int numSplits)
    {
        NumberSequenceIterator[] splits = iter.Split(numSplits);

        Assert.Equal(numSplits, splits.Length);

        // test start and end of range
        Assert.Equal(iter.From, splits[0].From);
        Assert.Equal(iter.To, splits[numSplits - 1].To);

        // test continuous range
        for (int i = 1; i < splits.Length; i++)
        {
            Assert.Equal(splits[i - 1].To + 1, splits[i].From);
        }

        TestMaxSplitDiff(splits);
    }

    private static void TestMaxSplitDiff(NumberSequenceIterator[] iters)
    {
        Int128[] sizes = iters.Select(iter => (Int128)iter.To - iter.From + 1).ToArray();

        Assert.InRange(sizes.Max() - sizes.Min(), 0, 1);
    }

    // ------------------------------------------------------------------------
    //  not in Java
    // ------------------------------------------------------------------------

    [Fact]
    public void TestIterate()
    {
        using var iterator = new NumberSequenceIterator(-1, 2);
        Assert.Equal(-1, iterator.From);

        Assert.True(iterator.MoveNext());
        Assert.Equal(-1, iterator.Current);
        Assert.Equal(-1L, ((IEnumerator)iterator).Current);
        Assert.Equal(0, iterator.From);
        Assert.Equal(2, iterator.To);
        Assert.Equal(3, iterator.MaximumNumberOfSplits);

        Assert.Equal([0, 1, 2], Remaining(iterator));
        Assert.False(iterator.MoveNext());
        Assert.Equal(3, iterator.From);
        Assert.Equal(0, iterator.MaximumNumberOfSplits);
        Assert.Throws<NotSupportedException>(iterator.Reset);
    }

    [Fact]
    public void TestEndAtMaxValue()
    {
        var iterator = new NumberSequenceIterator(long.MaxValue - 1, long.MaxValue);

        Assert.Equal([long.MaxValue - 1, long.MaxValue], Remaining(iterator));
        Assert.False(iterator.MoveNext());
        Assert.Throws<OverflowException>(() => iterator.From);
    }

    [Fact]
    public void TestSplitUpToMaxValue()
    {
        NumberSequenceIterator[] splits =
            new NumberSequenceIterator(long.MaxValue - 1, long.MaxValue).Split(4);

        Assert.Equal(
            [[long.MaxValue - 1], [long.MaxValue], [], []], splits.Select(split => Remaining(split)));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(1000)]
    public void TestSplitAllNumbers(int numSplits) =>
        TestSplitting(new NumberSequenceIterator(long.MinValue, long.MaxValue), numSplits);

    [Fact]
    public void TestSplitAfterSomeNumbers()
    {
        var iterator = new NumberSequenceIterator(1, 6);
        iterator.MoveNext();

        Assert.Equal([[2, 3, 4], [5, 6]], iterator.Split(2).Select(split => Remaining(split)));
        Assert.Equal([5, 6], Remaining(iterator.GetSplit(1, 2)));

        // splitting does not change the iterator
        Assert.Equal([2, 3, 4, 5, 6], Remaining(iterator));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public void TestSplitFinishedIterator(int numSplits)
    {
        var iterator = new NumberSequenceIterator(1, 1);
        iterator.MoveNext();

        NumberSequenceIterator[] splits = iterator.Split(numSplits);

        Assert.Equal(numSplits, splits.Length);
        Assert.All(splits, split => Assert.False(split.MoveNext()));
        Assert.All(splits, split => Assert.Equal((2, 1), (split.From, split.To)));
    }

    [Theory]
    [InlineData(0, 0, 1)]
    [InlineData(-5, 4, 10)]
    [InlineData(1L << 40, (1L << 40) + 1, 2)]
    [InlineData(int.MinValue, 0, int.MaxValue)]
    [InlineData(long.MinValue, long.MaxValue, int.MaxValue)]
    public void TestMaximumNumberOfSplits(long from, long to, int expected) =>
        Assert.Equal(expected, new NumberSequenceIterator(from, to).MaximumNumberOfSplits);

    [Fact]
    public void TestInvalidArguments()
    {
        Assert.Throws<ArgumentException>(() => new NumberSequenceIterator(1, 0));

        var iterator = new NumberSequenceIterator(0, 1);
        Assert.Throws<ArgumentException>(() => iterator.Split(0));
        Assert.Throws<ArgumentException>(() => iterator.GetSplit(0, 0));
        Assert.Throws<ArgumentException>(() => iterator.GetSplit(-1, 3));
        Assert.Throws<ArgumentException>(() => iterator.GetSplit(3, 3));
    }

    private static List<long> Remaining(IEnumerator<long> iterator)
    {
        var numbers = new List<long>();
        while (numbers.Count < 10 && iterator.MoveNext())
        {
            numbers.Add(iterator.Current);
        }
        return numbers;
    }
}
