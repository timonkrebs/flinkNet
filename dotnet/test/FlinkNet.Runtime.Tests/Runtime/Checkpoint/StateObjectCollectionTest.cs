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

using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Memory;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Runtime.Checkpoint;

/// <summary>Tests for <see cref="StateObjectCollection{T}"/>.</summary>
public class StateObjectCollectionTest
{
    private static readonly ByteStreamStateHandle One = new("one", [1]);

    private static readonly ByteStreamStateHandle Two = new("two", [1, 2]);

    [Fact]
    public void TestEmptyCollection()
    {
        StateObjectCollection<IStateObject> empty = StateObjectCollection.Empty<IStateObject>();
        Assert.Equal(0, empty.StateSize);
        Assert.Equal(0, empty.CheckpointedSize);
        Assert.Empty(empty);
        Assert.Throws<NotSupportedException>(() => empty.Add(One));
    }

    [Fact]
    public void TestForwardingCollectionMethods()
    {
        var wrapped = new List<IStreamStateHandle>();
        var collection = new StateObjectCollection<IStreamStateHandle>(wrapped);

        collection.Add(One);
        collection.Add(Two);
        Assert.Equal([One, Two], wrapped);
        Assert.Equal([One, Two], collection);
        Assert.Equal(2, collection.Count);
        Assert.False(collection.IsReadOnly);
        Assert.Contains(Two, collection);

        var copy = new IStreamStateHandle[2];
        collection.CopyTo(copy, 0);
        Assert.Equal([One, Two], copy);

        Assert.True(collection.Remove(One));
        Assert.False(collection.Remove(One));
        Assert.Equal([Two], wrapped);
        collection.Clear();
        Assert.Empty(wrapped);
    }

    [Fact]
    public void TestForwardingStateObjectMethods()
    {
        var handle = new CountingStateHandle(1, 2, 3);
        StateObjectCollection<CountingStateHandle> collection = StateObjectCollection.Singleton(handle);

        Assert.Equal(3, collection.StateSize);
        Assert.Equal(3, collection.CheckpointedSize);
        var collector = new StateObjectSizeStatsCollector();
        collection.CollectSizeStats(collector);
        Assert.Equal(3, Assert.Single(collector.Stats).Value);
        collection.DiscardState();
        Assert.Equal(1, handle.Discarded);
    }

    [Fact]
    public void TestHasState()
    {
        var stateObjects = new StateObjectCollection<IStateObject?>([]);
        Assert.False(stateObjects.HasState);

        stateObjects = new StateObjectCollection<IStateObject?>([null]);
        Assert.False(stateObjects.HasState);

        stateObjects = new StateObjectCollection<IStateObject?>([One]);
        Assert.True(stateObjects.HasState);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestNullsAreIgnored()
    {
        var stateObjects = new StateObjectCollection<IStateObject?>([null, One, null, Two]);

        Assert.Equal(3, stateObjects.StateSize);
        Assert.Equal(3, stateObjects.CheckpointedSize);
        stateObjects.CollectSizeStats(new StateObjectSizeStatsCollector());
        stateObjects.DiscardState();
        Assert.True(stateObjects.Equals(new StateObjectCollection<IStateObject?>([One, Two, null, null])));
        Assert.False(stateObjects.Equals(new StateObjectCollection<IStateObject?>([One, Two, Two, null])));
    }

    /// <summary>Not in Java, whose hash code depends on the order.</summary>
    [Fact]
    public void TestOrderDoesNotMatterForEquality()
    {
        StateObjectCollection<IStreamStateHandle> Create(params IStreamStateHandle[] handles) => new(handles);

        Assert.True(Create(One, Two).Equals(Create(Two, One)));
        Assert.Equal(Create(One, Two).GetHashCode(), Create(Two, One).GetHashCode());
        Assert.NotEqual(Create(One, Two).GetHashCode(), Create(One, One).GetHashCode());
        Assert.True(Create(One, Two, One).Equals(Create(One, One, Two)));

        Assert.False(Create(One, Two).Equals(Create(One)));
        Assert.False(Create(One, Two).Equals(Create(One, One)));
        Assert.False(Create(One, One, Two).Equals(Create(One, Two, Two)));
        Assert.False(Create(One).Equals(null));
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestDiscardsAllDespiteFailures()
    {
        var handle = new CountingStateHandle();
        var stateObjects = new StateObjectCollection<IStateObject>([new FailingState(), handle]);

        Assert.Throws<IOException>(stateObjects.DiscardState);
        Assert.Equal(1, handle.Discarded);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestSingletonOrEmpty()
    {
        Assert.Equal([One], StateObjectCollection.SingletonOrEmpty<IStreamStateHandle>(One));
        Assert.Empty(StateObjectCollection.SingletonOrEmpty<IStreamStateHandle>(null));
        Assert.Empty(StateObjectCollection.EmptyIfNull<IStreamStateHandle>(null));
        Assert.Equal("StateObjectCollection{[" + One + "]}", StateObjectCollection.Singleton(One).ToString());
    }

    private sealed class FailingState : IStateObject
    {
        public long StateSize => 1;

        public void DiscardState() => throw new IOException("expected");
    }
}
