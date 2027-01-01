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

using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Tuples;
using FlinkNet.Runtime.State;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Runtime.State;

/// <summary>
/// Tests for <see cref="KeyGroupRangeAssignment"/>.
///
/// <para>Not in Java. The expected numbers of the first three tests are results of Java. They cannot change
/// without losing the state of existing jobs.</para>
/// </summary>
public class KeyGroupRangeAssignmentTest
{
    [Fact]
    public void TestAssignToKeyGroup()
    {
        AssertKeyGroup("customer 1", 3, 27267, 0);
        AssertKeyGroup("Zürich €😀", 110, 20846, 3);
        AssertKeyGroup("", 94, 31198, 2);
        AssertKeyGroup(true, 77, 11725, 2);
        AssertKeyGroup(42, 29, 28189, 0);
        AssertKeyGroup(-7, 33, 15777, 1);
        AssertKeyGroup((1L << 40) + 3, 104, 16616, 3);
        AssertKeyGroup(1.5, 65, 833, 2);
        AssertKeyGroup(new DateOnly(2026, 12, 30), 123, 16763, 3);
        AssertKeyGroup(new Guid("0f8fad5b-d9cb-469f-a165-70867728950e"), 64, 31680, 2);
        AssertKeyGroup(Tuple2.Of("customer 1", 7L), 82, 32210, 2);

        // the declared type does not matter
        AssertKeyGroup<object>("customer 1", 3, 27267, 0);
        AssertKeyGroup<IComparable>(42, 29, 28189, 0);
        AssertKeyGroup<int?>(42, 29, 28189, 0);
    }

    private static void AssertKeyGroup<TKey>(TKey key, int of128, int of32768, int parallelOperator)
    {
        Assert.Equal(of128, KeyGroupRangeAssignment.AssignToKeyGroup(key, 128));
        Assert.Equal(of32768, KeyGroupRangeAssignment.AssignToKeyGroup(key, 32768));
        Assert.Equal(parallelOperator, KeyGroupRangeAssignment.AssignKeyToParallelOperator(key, 128, 4));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(7)]
    [InlineData(100)]
    [InlineData(128)]
    [InlineData(32768)]
    public void TestComputeKeyGroupForKeyHash(int maxParallelism)
    {
        foreach (int keyHash in Enumerable.Range(-1000, 2000).Concat([int.MinValue, int.MaxValue]))
        {
            Assert.Equal(
                MathUtils.MurmurHash(keyHash) % maxParallelism,
                KeyGroupRangeAssignment.ComputeKeyGroupForKeyHash(keyHash, maxParallelism));
        }
    }

    [Theory]
    [InlineData(128, 3, new[] { 0, 1, 2 }, "[0, 42] [43, 85] [86, 127]")]
    [InlineData(128, 128, new[] { 0, 1, 64, 127 }, "[0, 0] [1, 1] [64, 64] [127, 127]")]
    [InlineData(32768, 7, new[] { 0, 1, 3, 6 }, "[0, 4681] [4682, 9362] [14044, 18724] [28087, 32767]")]
    [InlineData(10, 3, new[] { 0, 1, 2 }, "[0, 3] [4, 6] [7, 9]")]
    [InlineData(4096, 1000, new[] { 0, 1, 500, 999 }, "[0, 4] [5, 8] [2048, 2052] [4092, 4095]")]
    public void TestComputeKeyGroupRangeForOperatorIndex(
        int maxParallelism, int parallelism, int[] operatorIndexes, string expected) =>
        Assert.Equal(
            expected,
            string.Join(
                " ",
                operatorIndexes.Select(index => KeyGroupRangeAssignment
                    .ComputeKeyGroupRangeForOperatorIndex(maxParallelism, parallelism, index)
                    .PrettyPrintInterval())));

    [Theory]
    [InlineData(1, 128)]
    [InlineData(85, 128)]
    [InlineData(86, 256)]
    [InlineData(100, 256)]
    [InlineData(171, 256)]
    [InlineData(1000, 2048)]
    [InlineData(21845, 32768)]
    [InlineData(21846, 32768)]
    [InlineData(32768, 32768)]
    public void TestComputeDefaultMaxParallelism(int parallelism, int expected) =>
        Assert.Equal(expected, KeyGroupRangeAssignment.ComputeDefaultMaxParallelism(parallelism));

    /// <summary>Each key group belongs to exactly one instance, the one that gets the records with its
    /// keys.</summary>
    [Theory]
    [InlineData(128)]
    [InlineData(100)]
    [InlineData(7)]
    [InlineData(1)]
    public void TestRangesCoverAllKeyGroups(int maxParallelism)
    {
        for (int parallelism = 1; parallelism <= maxParallelism; parallelism++)
        {
            int p = parallelism;
            Assert.Equal(
                Enumerable.Range(0, maxParallelism).Select(keyGroup => (
                    KeyGroupRangeAssignment.ComputeOperatorIndexForKeyGroup(
                        maxParallelism, p, keyGroup), keyGroup)),
                Enumerable.Range(0, parallelism).SelectMany(index => KeyGroupRangeAssignment
                    .ComputeKeyGroupRangeForOperatorIndex(maxParallelism, p, index)
                    .Select(keyGroup => (index, keyGroup))));
        }
    }

    [Fact]
    public void TestInvalidArguments()
    {
        Assert.Throws<ArgumentNullException>(
            () => KeyGroupRangeAssignment.AssignToKeyGroup<string?>(null, 128));
        Assert.Throws<InvalidTypesException>(
            () => KeyGroupRangeAssignment.AssignToKeyGroup(new Uri("http://localhost"), 128));

        ArgumentException e = Assert.Throws<ArgumentException>(
            () => KeyGroupRangeAssignment.ComputeKeyGroupRangeForOperatorIndex(4, 5, 0));
        Assert.Equal("Maximum parallelism must not be smaller than parallelism.", e.Message);
        foreach (int parallelism in new[] { 0, -1, 32769 })
        {
            e = Assert.Throws<ArgumentException>(
                () => KeyGroupRangeAssignment.CheckParallelismPreconditions(parallelism));
            Assert.Equal($"Operator parallelism not within bounds: {parallelism}", e.Message);
            Assert.Throws<ArgumentException>(
                () => KeyGroupRangeAssignment.ComputeDefaultMaxParallelism(parallelism));
            Assert.Throws<ArgumentException>(
                () => KeyGroupRangeAssignment.ComputeKeyGroupRangeForOperatorIndex(128, parallelism, 0));

            // also for the maximum
            e = Assert.Throws<ArgumentException>(
                () => KeyGroupRangeAssignment.ComputeKeyGroupRangeForOperatorIndex(parallelism, 1, 0));
            Assert.Equal($"Operator parallelism not within bounds: {parallelism}", e.Message);
        }
    }
}
