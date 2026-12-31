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

using System.Collections.Immutable;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Util;

/// <summary>Tests for <see cref="JavaEqualityComparer{T}"/>: dictionaries keyed by floating-point
/// values keep -0.0 and 0.0 apart, as a Java HashMap does (verified on a JDK).</summary>
public class JavaEqualityComparerTest
{
    [Fact]
    public void TestSignedZeroKeysAreDistinct()
    {
        Assert.Equal(2, Fill(new Dictionary<double, int>(JavaEqualityComparer<double>.Default), -0.0, 0.0));
        Assert.Equal(2, Fill(new Dictionary<float, int>(JavaEqualityComparer<float>.Default), -0.0f, 0.0f));
        Assert.False(JavaEqualityComparer<double?>.Default.Equals(-0.0, 0.0));
        Assert.True(JavaEqualityComparer<double?>.Default.Equals(null, null));
        Assert.Equal(2, Fill(new Dictionary<object, int>(JavaEqualityComparer<object>.Default), -0.0, 0.0));

        // NaN keys are equal to each other, in Java as in .NET
        Assert.Equal(1, Fill(
            new Dictionary<double, int>(JavaEqualityComparer<double>.Default),
            double.NaN,
            BitConverter.Int64BitsToDouble(unchecked((long)0xfff8000000000001UL))));
    }

    /// <summary>Collection keys compare structurally, as in a Java HashMap whose keys are lists,
    /// maps or sets; arrays keep identity semantics, as in Java.</summary>
    [Fact]
    public void TestCollectionKeysCompareStructurally()
    {
        Assert.Equal(1, Fill(
            new Dictionary<IList<int>, int>(JavaEqualityComparer<IList<int>>.Default),
            new List<int> { 1, 2 },
            new List<int> { 1, 2 }));
        Assert.Equal(1, Fill(
            new Dictionary<List<int>, int>(JavaEqualityComparer<List<int>>.Default),
            new List<int> { 1, 2 },
            new List<int> { 1, 2 }));
        Assert.Equal(1, Fill(
            new Dictionary<HashSet<int>, int>(JavaEqualityComparer<HashSet<int>>.Default),
            new HashSet<int> { 1, 2 },
            new HashSet<int> { 2, 1 }));
        Assert.Equal(1, Fill(
            new Dictionary<IEnumerable<int>, int>(JavaEqualityComparer<IEnumerable<int>>.Default),
            new List<int> { 1 },
            new List<int> { 1 }));
        Assert.Equal(2, Fill(
            new Dictionary<int[], int>(JavaEqualityComparer<int[]>.Default),
            new[] { 1 },
            new[] { 1 }));
    }

    /// <summary>An <see cref="ImmutableSortedSet{T}"/> also implements the interface of a list.</summary>
    [Fact]
    public void TestSortedSetIsNoList()
    {
        IEqualityComparer<object> comparer = JavaEqualityComparer<object>.Default;
        ImmutableSortedSet<int> sortedSet = [1, 2];
        HashSet<int> set = [2, 1];
        List<int> list = [1, 2];

        Assert.True(comparer.Equals(sortedSet, set));
        Assert.True(comparer.Equals(set, sortedSet));
        Assert.Equal(comparer.GetHashCode(set), comparer.GetHashCode(sortedSet));
        Assert.False(comparer.Equals(sortedSet, list));
        Assert.False(comparer.Equals(list, sortedSet));
    }

    [Fact]
    public void TestOtherTypesUseTheDefaultComparer()
    {
        Assert.Same(EqualityComparer<int>.Default, JavaEqualityComparer<int>.Default);
        Assert.Same(EqualityComparer<string>.Default, JavaEqualityComparer<string>.Default);
    }

    private static int Fill<TKey>(Dictionary<TKey, int> map, TKey first, TKey second)
        where TKey : notnull
    {
        map[first] = 1;
        map[second] = 2;
        return map.Count;
    }
}
