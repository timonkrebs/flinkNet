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
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Runtime.State;

/// <summary>Tests for <see cref="StateSnapshotTransformers"/>. Not in Java, where only the tests of whole
/// backends use them.</summary>
public class StateSnapshotTransformersTest
{
    /// <summary>The snapshot can use the same list if there is nothing to change.</summary>
    [Fact]
    public void TestUnchangedList()
    {
        var transformer =
            new StateSnapshotTransformers.ListStateSnapshotTransformer<int>(new EvenTimesTen(0));
        IList<int> list = [1, 3, 5];
        IList<int> transformed = list;
        Assert.True(transformer.FilterOrTransform(ref transformed));
        Assert.Same(list, transformed);
    }

    [Fact]
    public void TestTransformList()
    {
        var transformer =
            new StateSnapshotTransformers.ListStateSnapshotTransformer<int>(new EvenTimesTen(5));
        IList<int> list = [1, 2, 5, 3, 4, 5];
        IList<int> transformed = list;
        Assert.True(transformer.FilterOrTransform(ref transformed));
        Assert.Equal([1, 20, 3, 40], transformed);

        // the state itself is unchanged
        Assert.Equal([1, 2, 5, 3, 4, 5], list);

        transformed = [5, 5];
        Assert.False(transformer.FilterOrTransform(ref transformed));
    }

    /// <summary>With this strategy, only the first elements are left out.</summary>
    [Fact]
    public void TestStopOnFirstIncluded()
    {
        var elementTransformer = new SkipFives();
        var transformer = new StateSnapshotTransformers.ListStateSnapshotTransformer<int>(elementTransformer);
        IList<int> list = [5, 5, 2, 5, 3];
        Assert.True(transformer.FilterOrTransform(ref list));
        Assert.Equal([2, 5, 3], list);
        Assert.Equal(3, elementTransformer.NumberOfCalls);

        IList<int> unchanged = [1, 5];
        IList<int> transformed = unchanged;
        Assert.True(transformer.FilterOrTransform(ref transformed));
        Assert.Same(unchanged, transformed);

        list = [5];
        Assert.False(transformer.FilterOrTransform(ref list));
        list = [];
        Assert.False(transformer.FilterOrTransform(ref list));
    }

    [Fact]
    public void TestTransformMap()
    {
        var transformer =
            new StateSnapshotTransformers.MapStateSnapshotTransformer<string, int>(new EvenTimesTen(5));
        IDictionary<string, int> map =
            new Dictionary<string, int> { ["a"] = 1, ["b"] = 2, ["c"] = 5, ["d"] = 4 };
        IDictionary<string, int> transformed = map;
        Assert.True(transformer.FilterOrTransform(ref transformed));
        Assert.Equal(new Dictionary<string, int> { ["a"] = 1, ["b"] = 20, ["d"] = 40 }, transformed);
        Assert.Equal(new Dictionary<string, int> { ["a"] = 1, ["b"] = 2, ["c"] = 5, ["d"] = 4 }, map);

        IDictionary<string, int> unchanged = new Dictionary<string, int> { ["a"] = 1 };
        transformed = unchanged;
        Assert.True(transformer.FilterOrTransform(ref transformed));
        Assert.Same(unchanged, transformed);

        transformed = new Dictionary<string, int> { ["a"] = 5 };
        Assert.False(transformer.FilterOrTransform(ref transformed));

        // unlike a list, a map that was empty before is kept, as in Java
        transformed = new Dictionary<string, int>();
        Assert.True(transformer.FilterOrTransform(ref transformed));
    }

    /// <summary>The snapshot tells the same keys apart as the state.</summary>
    [Fact]
    public void TestKeepComparerOfMap()
    {
        var transformer =
            new StateSnapshotTransformers.MapStateSnapshotTransformer<double, int>(new EvenTimesTen(5));
        IDictionary<double, int> map = new Dictionary<double, int>(JavaEqualityComparer<double>.Default)
        {
            [1] = 5,
            [0.0] = 1,
            [-0.0] = 3,
        };
        Assert.True(transformer.FilterOrTransform(ref map));
        Assert.Equal(2, map.Count);
    }

    /// <summary>Multiplies even numbers by ten, and leaves out one number.</summary>
    private sealed class EvenTimesTen(int excluded) : IStateSnapshotTransformer<int>
    {
        public bool FilterOrTransform(ref int value)
        {
            bool isIncluded = value != excluded;
            value = value % 2 == 0 ? value * 10 : value;
            return isIncluded;
        }
    }

    private sealed class SkipFives : ICollectionStateSnapshotTransformer<int>
    {
        public int NumberOfCalls { get; private set; }

        TransformStrategy ICollectionStateSnapshotTransformer<int>.FilterStrategy =>
            TransformStrategy.StopOnFirstIncluded;

        public bool FilterOrTransform(ref int value)
        {
            NumberOfCalls++;
            return value != 5;
        }
    }
}
