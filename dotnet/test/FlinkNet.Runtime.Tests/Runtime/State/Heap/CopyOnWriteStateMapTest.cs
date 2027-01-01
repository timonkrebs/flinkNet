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

using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Heap;
using FlinkNet.Runtime.State.Internal;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Runtime.State.Heap;

/// <summary>Test for <see cref="CopyOnWriteStateMap{TKey, TNamespace, TState}"/>.</summary>
public class CopyOnWriteStateMapTest
{
    private static readonly ListSerializer<int> ListSerializer = new(IntSerializer.Instance);

    /// <summary>Testing the basic map operations.</summary>
    [Fact]
    public void TestPutGetRemoveContainsTransform()
    {
        var stateMap = new CopyOnWriteStateMap<int, int, IList<int>>(ListSerializer);
        IList<int> state11 = [41];
        IList<int> state21 = [42];
        IList<int> state12 = [43];

        stateMap.Put(1, 1, state11);
        Assert.Equal(state11, stateMap.Get(1, 1));
        Assert.Single(stateMap);

        stateMap.Put(2, 1, state21);
        Assert.Equal(state21, stateMap.Get(2, 1));
        Assert.Equal(2, stateMap.Count);

        stateMap.Put(1, 2, state12);
        Assert.Equal(state12, stateMap.Get(1, 2));
        Assert.Equal(3, stateMap.Count);

        Assert.True(stateMap.Contains(2, 1));
        Assert.False(stateMap.Contains(3, 1));
        Assert.False(stateMap.Contains(2, 3));
        Assert.Null(stateMap.Get(3, 1));

        stateMap.Put(2, 1, state12);
        Assert.Same(state12, stateMap.Get(2, 1));
        stateMap.Put(2, 1, state21);
        Assert.Equal(3, stateMap.Count);

        Assert.Equal(state21, stateMap.RemoveAndGetOld(2, 1));
        Assert.False(stateMap.Contains(2, 1));
        Assert.Equal(2, stateMap.Count);

        stateMap.Remove(1, 2);
        Assert.False(stateMap.Contains(1, 2));
        Assert.Single(stateMap);

        Assert.Null(stateMap.RemoveAndGetOld(4, 2));
        Assert.Single(stateMap);

        const int value = 4711;
        stateMap.Transform(1, 1, value, AppendToList.Instance);
        Assert.Equal([41, value], stateMap.Get(1, 1));

        Assert.False(stateMap.IsEmpty);
        stateMap.Remove(1, 1);
        Assert.True(stateMap.IsEmpty);
    }

    /// <summary>This test triggers incremental rehash and tests for corruptions.</summary>
    [Fact]
    public void TestIncrementalRehash()
    {
        var stateMap = new CopyOnWriteStateMap<int, int, IList<int>>(ListSerializer);
        int insert = 0;
        int remove = 0;
        while (!stateMap.IsRehashing)
        {
            stateMap.Put(insert++, 0, new List<int>());
            if (insert % 8 == 0)
            {
                stateMap.Remove(remove++, 0);
            }
        }
        Assert.Equal(insert - remove, stateMap.Count);
        while (stateMap.IsRehashing)
        {
            stateMap.Put(insert++, 0, new List<int>());
            if (insert % 8 == 0)
            {
                stateMap.Remove(remove++, 0);
            }
        }
        Assert.Equal(insert - remove, stateMap.Count);

        for (int i = 0; i < insert; ++i)
        {
            Assert.Equal(i >= remove, stateMap.Contains(i, 0));
        }
    }

    /// <summary>This test does some random modifications to a state map and a reference (hash map). Then
    /// draws snapshots, performs more modifications and checks snapshot integrity.</summary>
    [Fact]
    public void TestRandomModificationsAndCopyOnWriteIsolation()
    {
        var stateMap = new CopyOnWriteStateMap<int, int, IList<int>>(ListSerializer);
        var referenceMap = new Dictionary<(int, int), IList<int>>();
        var random = new Random(42);

        // holds snapshots from the map under test
        CopyOnWriteStateMap<int, int, IList<int>>.StateMapEntry?[]? snapshot = null;

        // holds a reference snapshot from our reference map that we compare against
        Dictionary<(int, int), IList<int>>? reference = null;

        int val = 0;
        int snapshotCounter = 0;
        int referencedSnapshotId = 0;
        IStateIncrementalVisitor<int, int, IList<int>> updatingIterator =
            stateMap.GetStateIncrementalVisitor(5);

        // the main loop for modifications
        for (int i = 0; i < 2_000_000; ++i)
        {
            int key = random.Next(20);
            int ns = random.Next(4);
            (int, int) compositeKey = (key, ns);
            int op = random.Next(10);
            IList<int>? state = null;
            IList<int>? referenceState = null;
            switch (op)
            {
                case 0 or 1:
                    state = stateMap.Get(key, ns);
                    referenceState = referenceMap.GetValueOrDefault(compositeKey);
                    if (state is null)
                    {
                        state = new List<int>();
                        stateMap.Put(key, ns, state);
                        referenceState = new List<int>();
                        referenceMap[compositeKey] = referenceState;
                    }
                    break;

                case 2 or 3:
                    stateMap.Put(key, ns, new List<int>());
                    referenceMap[compositeKey] = new List<int>();
                    break;

                case 4:
                    stateMap.Remove(key, ns);
                    referenceMap.Remove(compositeKey);
                    break;

                case 5:
                    state = stateMap.RemoveAndGetOld(key, ns);
                    referenceMap.Remove(compositeKey, out referenceState);
                    break;

                case 6:
                    // we give back the original, attempting to spot errors in to copy-on-write
                    int updateValue = random.Next(1000);
                    stateMap.Transform(key, ns, updateValue, AppendToList.Instance);
                    referenceMap[compositeKey] = AppendToList.Instance.Apply(
                        referenceMap.ContainsKey(compositeKey),
                        referenceMap.GetValueOrDefault(compositeKey),
                        updateValue)!;
                    break;

                default:
                    if (!updatingIterator.HasNext())
                    {
                        updatingIterator = stateMap.GetStateIncrementalVisitor(5);
                        if (!updatingIterator.HasNext())
                        {
                            break;
                        }
                    }
                    TestStateIteratorWithUpdate(
                        updatingIterator, stateMap, referenceMap, update: op == 8, remove: op == 9);
                    break;
            }

            if (stateMap.Count != referenceMap.Count)
            {
                Assert.Equal(referenceMap.Count, stateMap.Count);
            }

            if (state is not null)
            {
                Assert.NotNull(referenceState);
                // mutate the states a bit...
                if (random.Next(2) == 0 && state.Count > 0)
                {
                    state.RemoveAt(state.Count - 1);
                    referenceState.RemoveAt(referenceState.Count - 1);
                }
                else
                {
                    state.Add(val);
                    referenceState.Add(val);
                    ++val;
                }
            }
            AssertEqual(referenceState, state);

            // snapshot triggering / comparison / release
            if (i > 0 && i % 500 == 0)
            {
                if (snapshot is not null)
                {
                    // check our referenced snapshot
                    AssertEqual(reference!, snapshot);

                    if (i % 1_000 == 0)
                    {
                        // draw and release some other snapshot while holding on the old snapshot
                        ++snapshotCounter;
                        stateMap.SnapshotMapArrays();
                        stateMap.ReleaseSnapshot(snapshotCounter);
                    }

                    // release the snapshot after some time
                    if (i % 5_000 == 0)
                    {
                        snapshot = null;
                        reference = null;
                        stateMap.ReleaseSnapshot(referencedSnapshotId);
                    }
                }
                else
                {
                    // if there is no more referenced snapshot, we create one
                    ++snapshotCounter;
                    referencedSnapshotId = snapshotCounter;
                    snapshot = stateMap.SnapshotMapArrays();
                    reference =
                        referenceMap.ToDictionary(
                            entry => entry.Key, entry => (IList<int>)new List<int>(entry.Value));
                }
            }
        }
    }

    /// <summary>
    /// Test operations specific for StateIncrementalVisitor in
    /// <see cref="TestRandomModificationsAndCopyOnWriteIsolation"/>.
    ///
    /// <para>Check next, update and remove during global iteration of StateIncrementalVisitor.</para>
    /// </summary>
    private static void TestStateIteratorWithUpdate(
        IStateIncrementalVisitor<int, int, IList<int>> updatingIterator,
        CopyOnWriteStateMap<int, int, IList<int>> stateMap,
        Dictionary<(int, int), IList<int>> referenceMap,
        bool update,
        bool remove)
    {
        foreach (IStateEntry<int, int, IList<int>> stateEntry in updatingIterator.NextEntries())
        {
            (int, int) compositeKey = (stateEntry.Key, stateEntry.Namespace);
            AssertEqual(referenceMap[compositeKey], stateEntry.State);

            if (update)
            {
                var newState = new List<int>(stateEntry.State.Skip(1));
                updatingIterator.Update(stateEntry, newState);
                referenceMap[compositeKey] = new List<int>(newState);
                AssertEqual(newState, stateMap.Get(stateEntry.Key, stateEntry.Namespace));
            }

            if (remove)
            {
                updatingIterator.Remove(stateEntry);
                referenceMap.Remove(compositeKey);
            }
        }
    }

    /// <summary>This tests for the copy-on-write contracts, e.g. ensures that no copy-on-write is active
    /// after all snapshots are released.</summary>
    [Fact]
    public void TestCopyOnWriteContracts()
    {
        var stateMap = new CopyOnWriteStateMap<int, int, IList<int>>(ListSerializer);

        IList<int> originalState1 = [1];
        IList<int> originalState2 = [2];
        IList<int> originalState3 = [3];
        IList<int> originalState4 = [4];
        IList<int> originalState5 = [5];

        stateMap.Put(1, 1, originalState1);
        stateMap.Put(2, 1, originalState2);
        stateMap.Put(4, 1, originalState4);
        stateMap.Put(5, 1, originalState5);

        // no snapshot taken, we get the original back
        Assert.Same(originalState1, stateMap.Get(1, 1));
        CopyOnWriteStateMapSnapshot<int, int, IList<int>> snapshot1 = stateMap.StateSnapshot();
        // after snapshot1 is taken, we get a copy...
        IList<int>? copyState = stateMap.Get(1, 1);
        Assert.NotSame(originalState1, copyState);
        // ...and the copy is equal
        Assert.Equal(originalState1, copyState);

        // we make an insert AFTER snapshot1
        stateMap.Put(3, 1, originalState3);

        // on repeated lookups, we get the same copy because no further snapshot was taken
        Assert.Same(copyState, stateMap.Get(1, 1));

        // we take snapshot2
        CopyOnWriteStateMapSnapshot<int, int, IList<int>> snapshot2 = stateMap.StateSnapshot();
        // after the second snapshot, copy-on-write is active again for old entries
        Assert.NotSame(copyState, stateMap.Get(1, 1));
        // and equality still holds
        Assert.Equal(copyState, stateMap.Get(1, 1));

        // after releasing snapshot2
        stateMap.ReleaseSnapshot(snapshot2);
        // we still get the original of the untouched late insert (after snapshot1)
        Assert.Same(originalState3, stateMap.Get(3, 1));
        // but copy-on-write is still active for older inserts (before snapshot1)
        Assert.NotSame(originalState4, stateMap.Get(4, 1));

        // after releasing snapshot1
        stateMap.ReleaseSnapshot(snapshot1);
        // no copy-on-write is active
        Assert.Same(originalState5, stateMap.Get(5, 1));
    }

    [Fact]
    public void TestIteratingOverSnapshot()
    {
        var stateMap = new CopyOnWriteStateMap<int, int, IList<int>>(ListSerializer);
        for (int i = 1; i <= 5; i++)
        {
            stateMap.Put(i, 1, [i]);
        }

        CopyOnWriteStateMapSnapshot<int, int, IList<int>> snapshot = stateMap.StateSnapshot();
        Assert.Equal(
            ["(1, 1) = 1", "(2, 1) = 2", "(3, 1) = 3", "(4, 1) = 4", "(5, 1) = 5"],
            snapshot.GetEntries(null).Select(entry =>
                $"({entry.Key}, {entry.Namespace}) = {string.Join(", ", entry.State)}").Order());
    }

    [Fact]
    public void TestIteratingOverSnapshotWithTransform()
    {
        var stateMap = new CopyOnWriteStateMap<int, int, long>(LongSerializer.Instance);
        for (int i = 1; i <= 5; i++)
        {
            stateMap.Put(i, 1, 9 + i);
        }

        CopyOnWriteStateMapSnapshot<int, int, long> snapshot = stateMap.StateSnapshot();
        Assert.Equal(
            [(1, 1, 12), (2, 1, 13), (4, 1, 15), (5, 1, 16)],
            snapshot.GetEntries(new TestTransformer())
                .Select(entry => (entry.Key, entry.Namespace, entry.State))
                .Order());
        // the map itself does not change
        Assert.Equal(10, stateMap.Get(1, 1));
    }

    private sealed class TestTransformer : IStateSnapshotTransformer<long>
    {
        public bool FilterOrTransform(ref long value)
        {
            bool isIncluded = value != 12;
            value += 2;
            return isIncluded;
        }
    }

    /// <summary>This tests that snapshot can be released correctly.</summary>
    [Fact]
    public void TestSnapshotRelease()
    {
        var stateMap = new CopyOnWriteStateMap<int, int, int>(IntSerializer.Instance);
        for (int i = 0; i < 10; i++)
        {
            stateMap.Put(i, i, i);
        }

        CopyOnWriteStateMapSnapshot<int, int, int> snapshot = stateMap.StateSnapshot();
        Assert.False(snapshot.IsReleased);
        Assert.Contains(snapshot.SnapshotVersion, stateMap.SnapshotVersions);

        snapshot.Release();
        Assert.True(snapshot.IsReleased);
        Assert.Empty(stateMap.SnapshotVersions);

        // verify that snapshot will release itself only once
        snapshot.Release();
        Assert.Empty(stateMap.SnapshotVersions);
    }

    /// <summary>Not in Java: a map only releases its own snapshots, and each of them once.</summary>
    [Fact]
    public void TestReleaseOfUnknownSnapshot()
    {
        var stateMap = new CopyOnWriteStateMap<int, int, int>(IntSerializer.Instance);
        var otherStateMap = new CopyOnWriteStateMap<int, int, int>(IntSerializer.Instance);
        CopyOnWriteStateMapSnapshot<int, int, int> snapshot = stateMap.StateSnapshot();

        Assert.Throws<ArgumentException>(() => otherStateMap.ReleaseSnapshot(snapshot));
        stateMap.ReleaseSnapshot(snapshot);
        Assert.Throws<InvalidOperationException>(() => stateMap.ReleaseSnapshot(snapshot));
    }

    /// <summary>Not in Java: if the function throws an exception, the map does not change. Java adds an entry
    /// without state for a new key.</summary>
    [Fact]
    public void TestTransformWithFailingFunction()
    {
        var stateMap = new CopyOnWriteStateMap<int, int, IList<int>>(ListSerializer);
        stateMap.Put(1, 1, [1]);

        Assert.Throws<FlinkException>(() => stateMap.Transform(1, 1, 0, new FailingFunction()));
        Assert.Throws<FlinkException>(() => stateMap.Transform(2, 1, 0, new FailingFunction()));

        Assert.Single(stateMap);
        Assert.Equal([1], stateMap.Get(1, 1));
        Assert.False(stateMap.Contains(2, 1));
    }

    private sealed class FailingFunction : IStateTransformationFunction<IList<int>, int>
    {
        public IList<int>? Apply(bool hasPreviousState, IList<int>? previousState, int value) =>
            throw new FlinkException("expected");
    }

    /// <summary>Not in Java: namespaces are compared with <see cref="IEquatable{T}"/> if they implement
    /// it.</summary>
    [Fact]
    public void TestNamespaceThatOnlyImplementsIEquatable()
    {
        var stateMap = new CopyOnWriteStateMap<int, EquatableNamespace, int>(IntSerializer.Instance);
        stateMap.Put(1, new EquatableNamespace(1), 5);
        stateMap.Put(1, new EquatableNamespace(2), 6);
        stateMap.Put(1, new EquatableNamespace(1), 7);

        Assert.Equal(2, stateMap.Count);
        Assert.Equal(7, stateMap.Get(1, new EquatableNamespace(1)));
        Assert.True(stateMap.Contains(1, new EquatableNamespace(2)));
        stateMap.Remove(1, new EquatableNamespace(2));
        Assert.Single(stateMap);
    }

    /// <summary>Not in Java: a function that returns null removes the entry.</summary>
    [Fact]
    public void TestTransformToNull()
    {
        var stateMap = new CopyOnWriteStateMap<int, int, IList<int>>(ListSerializer);
        stateMap.Put(1, 1, [1]);

        stateMap.Transform(1, 1, 0, new RemovingFunction());
        stateMap.Transform(2, 1, 0, new RemovingFunction());

        Assert.Empty(stateMap);
    }

    private sealed class RemovingFunction : IStateTransformationFunction<IList<int>, int>
    {
        public IList<int>? Apply(bool hasPreviousState, IList<int>? previousState, int value) => null;
    }

    /// <summary>Not in Java: state can be read while it is enumerated, even if this continues a rehash. Java
    /// then misses some entries or returns them twice.</summary>
    [Fact]
    public void TestReadWhileEnumerating()
    {
        var stateMap = new CopyOnWriteStateMap<int, int, int>(IntSerializer.Instance);
        int count = 0;
        while (!stateMap.IsRehashing)
        {
            stateMap.Put(count, 0, count);
            count++;
        }

        var keys = new List<int>();
        foreach (IStateEntry<int, int, int> entry in stateMap)
        {
            keys.Add(entry.Key);
            Assert.Equal(count / 2, stateMap.Get(count / 2, 0));
        }

        Assert.Equal(Enumerable.Range(0, count), keys.Order());
    }

    /// <summary>Not in Java: a visitor also returns each entry once while a rehash has moved only some of
    /// them.</summary>
    [Fact]
    public void TestVisitorDuringRehash()
    {
        var stateMap = new CopyOnWriteStateMap<int, int, int>(IntSerializer.Instance);
        int count = 0;
        while (!stateMap.IsRehashing)
        {
            stateMap.Put(count, 0, count++);
        }

        for (; stateMap.IsRehashing; stateMap.Get(0, 0))
        {
            var keys = new List<int>();
            IStateIncrementalVisitor<int, int, int> visitor = stateMap.GetStateIncrementalVisitor(7);
            while (visitor.HasNext())
            {
                keys.AddRange(visitor.NextEntries().Select(entry => entry.Key));
            }

            Assert.Equal(Enumerable.Range(0, count), keys.Order());
            Assert.Empty(visitor.NextEntries());
        }
    }

    /// <summary>Not in Java: a visitor that changes the map also continues a rehash.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestVisitorContinuesRehash(bool remove)
    {
        var stateMap = new CopyOnWriteStateMap<int, int, int>(IntSerializer.Instance);
        for (int i = 0; !stateMap.IsRehashing; i++)
        {
            stateMap.Put(i, 0, i);
        }

        int count = stateMap.Count;
        var changed = new HashSet<int>();
        IStateIncrementalVisitor<int, int, int> visitor = stateMap.GetStateIncrementalVisitor(10);
        while (stateMap.IsRehashing)
        {
            Assert.True(visitor.HasNext());
            foreach (IStateEntry<int, int, int> entry in visitor.NextEntries().ToList())
            {
                changed.Add(entry.Key);
                if (remove)
                {
                    visitor.Remove(entry);
                }
                else
                {
                    visitor.Update(entry, -1);
                }
            }
        }

        Assert.InRange(changed.Count, 1, count / 2);
        Assert.Equal(remove ? count - changed.Count : count, stateMap.Count);
        Assert.Equal(
            Enumerable.Range(0, count).Select(key => changed.Contains(key) ? remove ? 0 : -1 : key),
            Enumerable.Range(0, count).Select(key => stateMap.Get(key, 0)));
    }

    /// <summary>Not in Java, where an iterator throws an exception in the same cases.</summary>
    [Fact]
    public void TestModificationWhileEnumerating()
    {
        var stateMap = new CopyOnWriteStateMap<int, int, int>(IntSerializer.Instance);
        stateMap.Put(1, 0, 1);
        stateMap.Put(2, 0, 2);

        IEnumerator<IStateEntry<int, int, int>> enumerator = stateMap.GetEnumerator();
        Assert.True(enumerator.MoveNext());
        stateMap.Put(1, 0, 3); // does not add an entry
        Assert.True(enumerator.MoveNext());
        Assert.False(enumerator.MoveNext());

        enumerator = stateMap.GetEnumerator();
        Assert.True(enumerator.MoveNext());
        stateMap.Put(3, 0, 3);
        Assert.Throws<InvalidOperationException>(() => enumerator.MoveNext());

        enumerator = stateMap.GetEnumerator();
        Assert.True(enumerator.MoveNext());
        stateMap.Remove(3, 0);
        Assert.Throws<InvalidOperationException>(() => enumerator.MoveNext());
    }

    /// <summary>Not in Java: snapshots contain all entries, even if the map is just growing.</summary>
    [Fact]
    public void TestSnapshotsWhileRehashing()
    {
        var stateMap = new CopyOnWriteStateMap<int, int, int>(IntSerializer.Instance);
        for (int i = 0; i < 5_000; i++)
        {
            stateMap.Put(i, 0, i);
            if (i % 7 == 0)
            {
                CopyOnWriteStateMapSnapshot<int, int, int> snapshot = stateMap.StateSnapshot();
                stateMap.Put(i, 0, -1);
                stateMap.Remove(i / 2, 0);

                int sum = 0;
                int count = 0;
                foreach (IStateEntry<int, int, int> entry in snapshot.GetEntries(null))
                {
                    sum += entry.State;
                    count++;
                    Assert.Equal(entry.Key, entry.State);
                }
                Assert.Equal(i + 1, count);
                Assert.Equal(i * (i + 1) / 2, sum);

                snapshot.Release();
                stateMap.Put(i, 0, i);
                stateMap.Put(i / 2, 0, i / 2);
            }
        }
    }

    private static void AssertEqual(IList<int>? expected, IList<int>? actual)
    {
        if (expected is null ? actual is not null : actual is null || !expected.SequenceEqual(actual))
        {
            Assert.Equal(expected, actual);
        }
    }

    private static void AssertEqual(
        Dictionary<(int, int), IList<int>> reference,
        CopyOnWriteStateMap<int, int, IList<int>>.StateMapEntry?[] snapshot)
    {
        int count = 0;
        foreach (CopyOnWriteStateMap<int, int, IList<int>>.StateMapEntry? chain in snapshot)
        {
            for (CopyOnWriteStateMap<int, int, IList<int>>.StateMapEntry? entry = chain;
                entry is not null;
                entry = entry.Next)
            {
                AssertEqual(reference[(entry.Key, entry.Namespace)], entry.State);
                count++;
            }
        }
        Assert.Equal(reference.Count, count);
    }

    private sealed class AppendToList : IStateTransformationFunction<IList<int>, int>
    {
        public static readonly AppendToList Instance = new();

        public IList<int>? Apply(bool hasPreviousState, IList<int>? previousState, int value)
        {
            previousState ??= new List<int>();
            previousState.Add(value);
            return previousState;
        }
    }

    private sealed class EquatableNamespace(int id) : IEquatable<EquatableNamespace>
    {
        private readonly int _id = id;

        public bool Equals(EquatableNamespace? other) => _id == other?._id;

        public override int GetHashCode() => _id;
    }
}

/// <summary>Calls the methods of a <see cref="StateMap{TKey, TNamespace, TState}"/> without the hash code of
/// the key.</summary>
internal static class StateMapExtensions
{
    private static int Hash<TKey>(TKey key) => ContentEqualityComparer<TKey>.Default.GetHashCode(key);

    public static TState? Get<TKey, TNamespace, TState>(
        this StateMap<TKey, TNamespace, TState> map, TKey key, TNamespace ns) =>
        map.TryGetValue(key, Hash(key), ns, out TState? state) ? state : default;

    public static bool Contains<TKey, TNamespace, TState>(
        this StateMap<TKey, TNamespace, TState> map,
        TKey key,
        TNamespace ns) => map.ContainsKey(key, Hash(key), ns);

    public static void Put<TKey, TNamespace, TState>(
        this StateMap<TKey, TNamespace, TState> map, TKey key, TNamespace ns, TState state) =>
        map.Put(key, Hash(key), ns, state);

    public static void Remove<TKey, TNamespace, TState>(
        this StateMap<TKey, TNamespace, TState> map,
        TKey key,
        TNamespace ns) => map.Remove(key, Hash(key), ns);

    public static TState? RemoveAndGetOld<TKey, TNamespace, TState>(
        this StateMap<TKey, TNamespace, TState> map, TKey key, TNamespace ns) =>
        map.TryRemove(key, Hash(key), ns, out TState? state) ? state : default;

    public static void Transform<TKey, TNamespace, TState, T>(
        this StateMap<TKey, TNamespace, TState> map,
        TKey key,
        TNamespace ns,
        T value,
        IStateTransformationFunction<TState, T> transformation) =>
        map.Transform(key, Hash(key), ns, value, transformation);
}
