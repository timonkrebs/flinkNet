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
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Hashmap;
using FlinkNet.Runtime.State.Heap;
using FlinkNet.Runtime.State.Internal;
using FlinkNet.Runtime.State.Storage;
using FlinkNet.Runtime.State.Ttl;
using Xunit;
using static FlinkNet.Tests.Runtime.State.Ttl.TtlStateTestContext.TestValue;

namespace FlinkNet.Tests.Runtime.State.Ttl;

/// <summary>State TTL base test suite.</summary>
public abstract class TtlStateTestBase : AbstractStateBackendTest
{
    private const long Ttl = 100;
    private const int NumberOfKeyGroups = 10;

    private const int DefaultCapacity = CopyOnWriteStateMap<string, string, string>.DefaultCapacity;
    private const int IncCleanupAllKeys =
        ((DefaultCapacity >> 1) + (DefaultCapacity >> 2) + 1) * NumberOfKeyGroups;

    /// <summary>How often state has to be accessed until the cleanup has seen all state of a small key group,
    /// if it checks five entries at a time.</summary>
    private const int AccessesForAllPositions = (DefaultCapacity / 5) + 2;

    private readonly MockTtlTimeProvider _time = new();
    private ICheckpointableKeyedStateBackend<string> _backend = null!;
    private TtlStateTestContext _context = null!;
    private StateTtlConfig _ttlConfig = StateTtlConfig.Disabled;
    private string _currentNamespace = "";

    protected TtlStateTestBase() => TimeProvider = _time;

    /// <summary>The names of all contexts.</summary>
    public static TheoryData<string> Contexts => GetContexts(_ => true);

    /// <summary>The names of the contexts whose state can be merged.</summary>
    public static TheoryData<string> MergingContexts => GetContexts(context => context.IsMerging);

    private static TheoryData<string> GetContexts(Func<TtlStateTestContext, bool> filter)
    {
        var data = new TheoryData<string>();
        foreach ((string name, Func<TtlStateTestContext> create) in TtlStateTestContext.All)
        {
            if (filter(create()))
            {
                data.Add(name);
            }
        }

        return data;
    }

    protected virtual bool IncrementalCleanupSupported => false;

    private void InitTest(
        string context,
        StateTtlConfig.UpdateType updateType = StateTtlConfig.UpdateType.OnCreateAndWrite,
        StateTtlConfig.StateVisibility visibility = StateTtlConfig.StateVisibility.NeverReturnExpired,
        long ttl = Ttl) =>
        InitTest(
            context,
            GetConfBuilder(ttl)
                .SetUpdateType(updateType)
                .SetStateVisibility(visibility)
                .DisableCleanupInBackground()
                .Build());

    private static StateTtlConfig.Builder GetConfBuilder(long ttl) =>
        StateTtlConfig.NewBuilder(TimeSpan.FromTicks(Math.Min(ttl, long.MaxValue / 10_000) * 10_000));

    private void InitTest(string context, StateTtlConfig ttlConfig)
    {
        _context = TtlStateTestContext.All[context]();
        _ttlConfig = ttlConfig;
        CreateBackend(null);
    }

    /// <summary>Creates the backend and the state, and restores a snapshot.</summary>
    private void CreateBackend(IKeyedStateHandle? snapshot)
    {
        _backend?.Dispose();
        _backend = CreateKeyedBackend(
            StringSerializer.Instance, NumberOfKeyGroups, new KeyGroupRange(
                0, NumberOfKeyGroups - 1), snapshot);
        _backend.SetCurrentKey("defaultKey");
        _context.CreateState(_backend, _ttlConfig);
        SetCurrentNamespace("defaultNamespace");
    }

    private void SetCurrentNamespace(string ns)
    {
        _currentNamespace = ns;
        _context.SetCurrentNamespace(ns);
    }

    private void TakeAndRestoreSnapshot() => CreateBackend(RunSnapshot(_backend));

    /// <summary>Checks whether the backend still has the state of the current key and namespace, expired or
    /// not.</summary>
    private void AssertOriginalState(bool exists) =>
        Assert.Equal(
            exists, _backend.GetKeys(_context.Name, _currentNamespace).Contains(_backend.CurrentKey));

    [Theory]
    [MemberData(nameof(Contexts))]
    public void TestNonExistentValue(string context)
    {
        InitTest(context);
        _context.AssertState(null);
    }

    [Fact]
    public void TestValueSetNull()
    {
        CreateBackendWith(out IValueState<string> state);
        state.Update("a");
        Assert.Equal("a", state.Value());

        // Update null and we get empty.
        state.Update(null);
        Assert.Null(state.Value());
        Assert.Equal(0, NumEntries(_backend));
    }

    /// <summary>Creates a backend with a state whose expired values are visible.</summary>
    private void CreateBackendWith(out IValueState<string> state)
    {
        _backend = CreateKeyedBackend(StringSerializer.Instance);
        _backend.SetCurrentKey("defaultKey");
        var descriptor = new ValueStateDescriptor<string>("value");
        descriptor.EnableTimeToLive(
            GetConfBuilder(Ttl)
                .SetStateVisibility(StateTtlConfig.StateVisibility.ReturnExpiredIfNotCleanedUp)
                .Build());
        state = GetState(_backend, descriptor);
    }

    [Theory]
    [MemberData(nameof(Contexts))]
    public void TestExactExpirationOnWrite(string context)
    {
        InitTest(
            context,
            StateTtlConfig.UpdateType.OnCreateAndWrite,
            StateTtlConfig.StateVisibility.NeverReturnExpired);
        TakeAndRestoreSnapshot();

        _time.Time = 0;
        _context.Update(Empty);
        TakeAndRestoreSnapshot();

        _time.Time = 20;
        _context.AssertState(Empty);
        TakeAndRestoreSnapshot();

        _time.Time = 50;
        _context.Update(Unexpired);
        TakeAndRestoreSnapshot();

        _time.Time = 120;
        _context.AssertState(Unexpired);
        TakeAndRestoreSnapshot();

        _time.Time = 170;
        _context.Update(Expired);
        TakeAndRestoreSnapshot();

        _time.Time = 220;
        _context.AssertState(Expired);
        TakeAndRestoreSnapshot();

        _time.Time = 300;
        AssertOriginalState(exists: true);
        _context.AssertState(null);

        // Original state should be cleared on access
        AssertOriginalState(exists: false);
    }

    [Theory]
    [MemberData(nameof(Contexts))]
    public void TestRelaxedExpirationOnWrite(string context)
    {
        InitTest(
            context,
            StateTtlConfig.UpdateType.OnCreateAndWrite,
            StateTtlConfig.StateVisibility.ReturnExpiredIfNotCleanedUp);
        _time.Time = 0;
        _context.Update(Empty);
        TakeAndRestoreSnapshot();

        _time.Time = 120;
        _context.AssertState(Empty);

        // Original state should be cleared on access
        AssertOriginalState(exists: false);
        _context.AssertState(null);
    }

    [Theory]
    [MemberData(nameof(Contexts))]
    public void TestExactExpirationOnRead(string context)
    {
        InitTest(
            context,
            StateTtlConfig.UpdateType.OnReadAndWrite,
            StateTtlConfig.StateVisibility.NeverReturnExpired);
        _time.Time = 0;
        _context.Update(Empty);
        TakeAndRestoreSnapshot();

        _time.Time = 50;
        _context.AssertState(Empty);
        TakeAndRestoreSnapshot();

        // Unexpired state should be available after read
        _time.Time = 120;
        _context.AssertState(Empty);
        TakeAndRestoreSnapshot();

        _time.Time = 250;
        _context.AssertState(null);
        AssertOriginalState(exists: false);
    }

    [Theory]
    [MemberData(nameof(Contexts))]
    public void TestRelaxedExpirationOnRead(string context)
    {
        InitTest(
            context,
            StateTtlConfig.UpdateType.OnReadAndWrite,
            StateTtlConfig.StateVisibility.ReturnExpiredIfNotCleanedUp);
        _time.Time = 0;
        _context.Update(Empty);
        TakeAndRestoreSnapshot();

        _time.Time = 50;
        _context.AssertState(Empty);
        TakeAndRestoreSnapshot();

        _time.Time = 170;
        _context.AssertState(Empty);
        _context.AssertState(null);
        AssertOriginalState(exists: false);
    }

    [Theory]
    [MemberData(nameof(Contexts))]
    public void TestExpirationTimestampOverflow(string context)
    {
        InitTest(context, ttl: long.MaxValue);
        _time.Time = 10;
        _context.Update(Empty);
        TakeAndRestoreSnapshot();

        _time.Time = 50;
        _context.AssertState(Empty);
    }

    /// <summary>Not in Java.</summary>
    [Theory]
    [MemberData(nameof(Contexts))]
    public void TestClear(string context)
    {
        InitTest(context);
        _context.Update(Empty);
        _context.Clear();
        AssertOriginalState(exists: false);
        _context.AssertState(null);
    }

    /// <summary>Not in Java: replacing a list also replaces the timestamps.</summary>
    [Fact]
    public void TestUpdateList()
    {
        IListState<string> state = CreateState(new ListStateDescriptor<string>("list"));
        _time.Time = 0;
        state.Add("a");
        _time.Time = 50;
        state.Update(["b", "c"]);
        _time.Time = 120;
        Assert.Equal(["b", "c"], state.Get()!.ToList());
        state.Update([]);
        Assert.Empty(state.Get()!);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestNullValues()
    {
        IListState<string> list = CreateState(new ListStateDescriptor<string>("list"));
        list.Add("a");
        Assert.Throws<ArgumentNullException>(() => list.Add(null!));
        Assert.Throws<ArgumentNullException>(() => list.AddAll(null!));
        Assert.Throws<ArgumentNullException>(() => list.AddAll(["b", null!]));
        Assert.Throws<ArgumentNullException>(() => list.Update(null!));
        Assert.Throws<ArgumentNullException>(() => list.Update(["b", null!]));
        Assert.Equal(["a"], list.Get()!.ToList());

        IMapState<string, string> map = CreateState(new MapStateDescriptor<string, string>("map"));
        map.Put("a", "1");
        map.PutAll(null!);
        Assert.Equal("1", Assert.Single(map.Entries()).Value);

        IReducingState<string> reducing =
            CreateState(new ReducingStateDescriptor<string>("reducing", (first, second) => first + second));
        reducing.Add("a");
        reducing.Add(null!);
        Assert.Null(reducing.Get());
        reducing.Add(null!);
        Assert.Null(reducing.Get());
        Assert.NotNull(RunSnapshot(_backend));
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestMapState()
    {
        IMapState<string, int> state = CreateState(new MapStateDescriptor<string, int>("map"));
        _time.Time = 0;
        state.Put("a", 1);
        _time.Time = 50;
        state.PutAll(new Dictionary<string, int> { ["b"] = 2, ["c"] = 3, ["d"] = 4 });
        state.Remove("d");
        state.Remove("e");
        Assert.Equal(["a", "b", "c"], state.Keys().Order());
        Assert.Equal([1, 2, 3], state.Values().Order());
        Assert.True(state.Contains("a"));

        _time.Time = 120;
        Assert.False(state.Contains("a"));
        Assert.Equal(0, state.Get("a"));
        Assert.Equal(2, state.Get("b"));
        Assert.Equal([new("b", 2), new("c", 3)], state.Entries().OrderBy(entry => entry.Key));
        Assert.False(state.IsEmpty());

        _time.Time = 150;
        Assert.Empty(state.Entries());
        Assert.True(state.IsEmpty());
        Assert.Equal(0, NumEntries(_backend));
    }

    /// <summary>Not in Java: reading only renews what has not expired yet. The rest does not come
    /// back.</summary>
    [Fact]
    public void TestReadingRenewsOnlyUnexpiredElements()
    {
        const StateTtlConfig.UpdateType OnRead = StateTtlConfig.UpdateType.OnReadAndWrite;
        IListState<string> list = CreateState(new ListStateDescriptor<string>("list"), OnRead);
        _time.Time = 0;
        list.Add("a");
        _time.Time = 50;
        list.Add("b");
        foreach (long time in new[] { 120, 121, 220 })
        {
            _time.Time = time;
            Assert.Equal(["b"], list.Get());
        }

        IMapState<string, int> map = CreateState(new MapStateDescriptor<string, int>("map"), OnRead);
        _time.Time = 0;
        map.Put("a", 1);
        _time.Time = 50;
        map.Put("b", 2);
        foreach (long time in new[] { 120, 121, 220 })
        {
            _time.Time = time;
            Assert.Equal([new("b", 2)], map.Entries());
        }
    }

    /// <summary>Not in Java: a missing value is not the same as a value that is null or 0.</summary>
    [Fact]
    public void TestMissingValue()
    {
        var state = (IInternalValueState<string, VoidNamespace, int>)CreateState(
            new ValueStateDescriptor<int>("value"));
        _time.Time = 0;
        Assert.False(state.TryGetValue(out _));
        state.Update(0);
        Assert.True(state.TryGetValue(out int value));
        Assert.Equal(0, value);
        _time.Time = 100;
        Assert.False(state.TryGetValue(out _));
        Assert.Equal(0, state.Value());
    }

    /// <summary>Not in Java: what the operators for windows use to merge state.</summary>
    [Fact]
    public void TestInternalAccess()
    {
        void Check<TValue, TOut>(
            IState state, TypeSerializer<TValue> valueSerializer, TValue first, TValue both)
        {
            var mergingState = (IInternalMergingState<string, VoidNamespace, string, TValue, TOut>)state;
            _time.Time = 0;
            Assert.False(mergingState.TryGetInternal(out _));
            mergingState.UpdateInternal(first);
            _time.Time = 50;
            Assert.True(mergingState.TryGetInternal(out TValue? value));
            Assert.Equal(first, value);
            mergingState.UpdateInternal(both);
            _time.Time = 149;
            Assert.True(mergingState.TryGetInternal(out value));
            Assert.Equal(both, value);
            _time.Time = 150;
            Assert.False(mergingState.TryGetInternal(out _));
            Assert.Equal(0, NumEntries(_backend));

            // without the timestamps
            Assert.Equal(valueSerializer, mergingState.ValueSerializer);
        }

        Check<string, string>(
            CreateState(new ReducingStateDescriptor<string>("reducing", (a, b) => a + b)),
            StringSerializer.Instance,
            "a",
            "ab");
        Check<string, string>(
            CreateState(new AggregatingStateDescriptor<string, string, string>("sum", new Concatenation())),
            StringSerializer.Instance,
            "a",
            "ab");
        Check<IList<string>, IEnumerable<string>>(
            CreateState(new ListStateDescriptor<string>("list")),
            new ListSerializer<string>(StringSerializer.Instance),
            ["a"],
            ["a", "b"]);
    }

    /// <summary>Not in Java.</summary>
    [Theory]
    [InlineData(0, 10, 9, false)]
    [InlineData(0, 10, 10, true)]
    [InlineData(-5, 10, 4, false)]
    [InlineData(-5, 10, 5, true)]
    [InlineData(-5, long.MaxValue, long.MaxValue - 6, false)]
    [InlineData(10, long.MaxValue, long.MaxValue - 1, false)]
    [InlineData(long.MaxValue - 5, 10, long.MaxValue - 1, false)]
    public void TestIsExpired(long timestamp, long ttl, long currentTimestamp, bool expected) =>
        Assert.Equal(expected, TtlUtils.IsExpired(timestamp, ttl, currentTimestamp));

    /// <summary>Creates a backend and a state whose values expire.</summary>
    private TState CreateState<TState, TValue>(
        StateDescriptor<TState, TValue> descriptor,
        StateTtlConfig.UpdateType updateType = StateTtlConfig.UpdateType.OnCreateAndWrite)
        where TState : IState
    {
        _backend = CreateKeyedBackend(StringSerializer.Instance);
        _backend.SetCurrentKey("defaultKey");
        descriptor.EnableTimeToLive(
            GetConfBuilder(Ttl).SetUpdateType(updateType).DisableCleanupInBackground().Build());
        return GetState(_backend, descriptor);
    }

    [Theory]
    [MemberData(nameof(MergingContexts))]
    public void TestMergeNamespaces(string context)
    {
        string[] namespaces =
        [
            "unsetNamespace1",
            "unsetNamespace2",
            "expiredNamespace",
            "expiredAndUpdatedNamespace",
            "unexpiredNamespace",
            "finalNamespace",
        ];
        var random = new Random(1);
        InitTest(context);

        int[] ApplyRandomUpdates(params string[] updatedNamespaces) =>
            [.. from ns in updatedNamespaces from _ in Enumerable.Range(0, 2) from i in Update(ns) select i];

        int[] Update(string ns)
        {
            SetCurrentNamespace(ns);
            return _context.AddRandomElements(random);
        }

        _time.Time = 0;
        ApplyRandomUpdates("expiredNamespace", "expiredAndUpdatedNamespace");
        TakeAndRestoreSnapshot();

        _time.Time = 120;
        int[] unexpired = ApplyRandomUpdates("expiredAndUpdatedNamespace", "unexpiredNamespace");
        TakeAndRestoreSnapshot();

        _time.Time = 150;
        int[] recent = ApplyRandomUpdates(
            "expiredAndUpdatedNamespace", "unexpiredNamespace", "finalNamespace");
        TakeAndRestoreSnapshot();

        _time.Time = 230;
        _context.MergeNamespaces("targetNamespace", namespaces);
        SetCurrentNamespace("targetNamespace");
        _context.AssertMergedState(unexpired, recent, 3);
        Assert.Equal(1, NumEntries(_backend));
    }

    /// <summary>Not in Java: if expired state is merged into a namespace whose state has expired as well,
    /// there is no visible state. In Java, the next snapshot fails, except for lists.</summary>
    [Theory]
    [MemberData(nameof(MergingContexts))]
    public void TestMergeExpiredNamespaces(string context)
    {
        InitTest(context);
        foreach (string ns in new[] { "target", "ns1", "ns2" })
        {
            SetCurrentNamespace(ns);
            _context.Update(Empty);
        }

        _time.Time = 120;
        _context.MergeNamespaces("target", ["ns1", "ns2"]);
        TakeAndRestoreSnapshot();
        SetCurrentNamespace("target");
        _context.AssertState(null);
        Assert.Equal(0, NumEntries(_backend));
        _context.Update(Expired);
        _context.AssertState(Expired);
    }

    [Theory]
    [MemberData(nameof(Contexts))]
    public void TestMultipleKeys(string context)
    {
        InitTest(context);
        CheckMultipleStateIds(id => _backend.SetCurrentKey(id), false);
    }

    [Theory]
    [MemberData(nameof(Contexts))]
    public void TestMultipleKeysWithSnapshotCleanup(string context)
    {
        InitTest(context, GetConfBuilder(Ttl).CleanupFullSnapshot().Build());

        // set time back after restore to see entry unexpired if it was not cleaned up in snapshot properly
        CheckMultipleStateIds(id => _backend.SetCurrentKey(id), true);
    }

    /// <summary>Not in Java: each key group has state that has expired, and state that has not.</summary>
    [Theory]
    [MemberData(nameof(Contexts))]
    public void TestSnapshotCleanupWithManyKeys(string context)
    {
        InitTest(context, GetConfBuilder(Ttl).CleanupFullSnapshot().Build());
        const int NumberOfKeys = 20 * NumberOfKeyGroups;
        _time.Time = 0;
        UpdateKeys(0, NumberOfKeys, Empty);
        _time.Time = 50;
        UpdateKeys(0, NumberOfKeys / 2, Unexpired);

        _time.Time = 120;
        TakeAndRestoreSnapshot();
        Assert.Equal(NumberOfKeys / 2, NumEntries(_backend));

        // what has expired is also gone if the time is set back
        _time.Time = 60;
        CheckUnexpiredKeys(0, NumberOfKeys / 2, Unexpired);
        _backend.SetCurrentKey((NumberOfKeys / 2).ToString("D"));
        _context.AssertState(null);
    }

    [Theory]
    [MemberData(nameof(Contexts))]
    public void TestMultipleNamespaces(string context)
    {
        InitTest(context);
        CheckMultipleStateIds(SetCurrentNamespace, false);
    }

    [Theory]
    [MemberData(nameof(Contexts))]
    public void TestMultipleNamespacesWithSnapshotCleanup(string context)
    {
        InitTest(context, GetConfBuilder(Ttl).CleanupFullSnapshot().Build());

        // set time back after restore to see entry unexpired if it was not cleaned up in snapshot properly
        CheckMultipleStateIds(SetCurrentNamespace, true);
    }

    private void CheckMultipleStateIds(Action<string> setId, bool timeBackAfterRestore)
    {
        // test empty storage snapshot/restore
        TakeAndRestoreSnapshot();

        _time.Time = 0;
        setId("id2");
        _context.Update(Empty);
        TakeAndRestoreSnapshot();

        _time.Time = 50;
        setId("id1");
        _context.Update(Empty);
        setId("id2");
        _context.Update(Unexpired);

        _time.Time = 120;
        TakeAndRestoreSnapshot();

        setId("id1");
        _context.AssertState(Empty);
        setId("id2");
        _context.AssertState(Unexpired);
        TakeAndRestoreSnapshot();

        _time.Time = 170;
        setId("id2");
        _context.Update(Expired);

        _time.Time = 230;
        TakeAndRestoreSnapshot();
        _time.Time = timeBackAfterRestore ? 170 : _time.Time;

        setId("id1");
        _context.AssertState(null);
        setId("id2");
        _context.AssertState(Expired);

        _time.Time = 300;
        TakeAndRestoreSnapshot();
        _time.Time = timeBackAfterRestore ? 230 : _time.Time;

        // Not in Java: nothing is left
        if (timeBackAfterRestore)
        {
            Assert.Equal(0, NumEntries(_backend));
        }

        setId("id1");
        _context.AssertState(null);
        setId("id2");
        _context.AssertState(null);
    }

    [Theory]
    [MemberData(nameof(Contexts))]
    public void TestSnapshotChangeRestore(string context)
    {
        InitTest(context);

        _time.Time = 0;
        _backend.SetCurrentKey("k1");
        _context.Update(Empty);

        _time.Time = 50;
        _backend.SetCurrentKey("k1");
        _context.Update(Unexpired);

        _time.Time = 100;
        _backend.SetCurrentKey("k2");
        _context.Update(Empty);

        IKeyedStateHandle? snapshot = RunSnapshot(_backend);

        _time.Time = 170;
        _backend.SetCurrentKey("k1");
        _context.Update(Expired);
        _backend.SetCurrentKey("k2");
        _context.Update(Unexpired);

        CreateBackend(snapshot);

        _time.Time = 180;
        _backend.SetCurrentKey("k1");
        _context.AssertState(null);
        _backend.SetCurrentKey("k2");
        _context.AssertState(Empty);
    }

    /// <summary>PORT NOTE: Java does not check the state.</summary>
    [Theory]
    [MemberData(nameof(Contexts))]
    public void TestRestoreTtlAndRegisterNonTtlStateCompatFailure(string context)
    {
        InitTest(context);
        _time.Time = 0;
        _context.Update(Empty);
        _ttlConfig = StateTtlConfig.Disabled;
        TakeAndRestoreSnapshot();

        // the state does not expire anymore
        _time.Time = 120;
        AssertEmptyAndUnexpired();

        // Not in Java: from now on, it expires again
        _ttlConfig = GetConfBuilder(Ttl).DisableCleanupInBackground().Build();
        TakeAndRestoreSnapshot();
        _time.Time = 219;
        AssertEmptyAndUnexpired();
        TakeAndRestoreSnapshot();
        _time.Time = 220;
        _context.AssertState(null);

        void AssertEmptyAndUnexpired()
        {
            // a list without a time to live is null if it is empty
            _context.AssertState(Empty);
            AssertOriginalState(exists: true);
        }
    }

    [Theory]
    [MemberData(nameof(Contexts))]
    public void TestIncrementalCleanupWholeState(string context)
    {
        if (!IncrementalCleanupSupported)
        {
            return;
        }

        InitTest(context, GetConfBuilder(Ttl).CleanupIncrementally(5, true).Build());
        _time.Time = 0;

        // create enough keys to trigger incremental rehash
        UpdateKeys(0, IncCleanupAllKeys, Empty);
        Assert.Equal(IncCleanupAllKeys, NumEntries(_backend));

        // expire all state
        _time.Time = 120;

        // trigger state clean up
        for (int i = 0; i < IncCleanupAllKeys; i++)
        {
            _backend.SetCurrentKey(i.ToString("D"));
        }

        // check all state cleaned up
        Assert.Equal(0, NumEntries(_backend));
    }

    [Theory]
    [MemberData(nameof(Contexts))]
    public void TestIncrementalCleanup(string context)
    {
        if (!IncrementalCleanupSupported)
        {
            return;
        }

        InitTest(context, GetConfBuilder(Ttl).CleanupIncrementally(5, true).Build());
        const int KeysToUpdate = (DefaultCapacity >> 3) * NumberOfKeyGroups;

        _time.Time = 0;

        // create enough keys to trigger incremental rehash
        UpdateKeys(0, IncCleanupAllKeys, Empty);

        _time.Time = 50;

        // update some
        UpdateKeys(0, KeysToUpdate, Unexpired);

        IRunnableFuture<SnapshotResult<IKeyedStateHandle>> snapshot = StartSnapshot(_backend, StreamFactory);

        // update more concurrently with snapshotting
        UpdateKeys(KeysToUpdate, KeysToUpdate * 2, Unexpired);

        _time.Time = 120; // expire rest
        TriggerMoreIncrementalCleanupByOtherOps();

        // check rest expired and cleanup updated
        CheckExpiredKeys(KeysToUpdate * 2, IncCleanupAllKeys);

        // PORT NOTE: Java writes the snapshot before the updates
        IKeyedStateHandle handle = FutureUtils.RunIfNotDoneAndGet(snapshot)!.JobManagerOwnedSnapshot!;

        // restore snapshot which should discard concurrent updates
        _time.Time = 50;
        CreateBackend(handle);

        // check rest unexpired, also after restore which should discard concurrent updates
        CheckUnexpiredKeys(KeysToUpdate, IncCleanupAllKeys, Empty);

        _time.Time = 120;

        // remove some
        for (int i = KeysToUpdate >> 1; i < KeysToUpdate + (KeysToUpdate >> 2); i++)
        {
            _backend.SetCurrentKey(i.ToString("D"));
            _context.Clear();
        }

        // check updated not expired
        CheckUnexpiredKeys(0, KeysToUpdate >> 1, Unexpired);

        TriggerMoreIncrementalCleanupByOtherOps();

        // check that concurrently updated and then restored with original values are expired
        CheckExpiredKeys(KeysToUpdate, KeysToUpdate * 2);

        _time.Time = 170;

        // check rest expired and cleanup updated
        CheckExpiredKeys(KeysToUpdate >> 1, IncCleanupAllKeys);

        // check updated expired
        CheckExpiredKeys(0, KeysToUpdate >> 1);
    }

    /// <summary>Not in Java: whatever the user does with the state of a key, some state of other keys is
    /// cleaned up.</summary>
    [Fact]
    public void TestIncrementalCleanupForEachAccess()
    {
        CheckCleanupForEachAccess(
            () => new ValueStateDescriptor<string>("state"),
            state => state.Update("1"),
            state => state.Value(),
            state => state.Update("2"),
            state => state.Update(null),
            state => state.Clear());
        CheckCleanupForEachAccess(
            () => new ListStateDescriptor<string>("state"),
            state => state.Add("1"),
            state => state.Get(),
            state => state.Add("2"),
            state => state.AddAll(["2"]),
            state => state.Update(["2"]));
        CheckCleanupForEachAccess(
            () => new MapStateDescriptor<string, string>("state"),
            state => state.Put("1", "1"),
            state => state.Get("1"),
            state => state.Contains("1"),
            state => state.Put("1", "2"),
            state => state.PutAll(new Dictionary<string, string> { ["1"] = "2" }),
            state => state.Remove("1"),
            state => state.Entries(),
            state => state.Keys(),
            state => state.Values(),
            state => state.IsEmpty());
        CheckCleanupForEachAccess(
            () => new ReducingStateDescriptor<string>("state", (first, second) => first + second),
            state => state.Add("1"),
            state => state.Get(),
            state => state.Add("2"));
        CheckCleanupForEachAccess(
            () => new AggregatingStateDescriptor<string, string, string>("state", new Concatenation()),
            state => state.Add("1"),
            state => state.Get(),
            state => state.Add("2"));
    }

    private void CheckCleanupForEachAccess<TState, TValue>(
        Func<StateDescriptor<TState, TValue>> newDescriptor,
        Action<TState> add,
        params Action<TState>[] accesses)
        where TState : IState
    {
        if (!IncrementalCleanupSupported)
        {
            return;
        }

        for (int i = 0; i < accesses.Length; i++)
        {
            using ICheckpointableKeyedStateBackend<int> backend =
                CreateStateWithCleanup(newDescriptor(), 5, out TState state);
            _time.Time = 0;
            backend.SetCurrentKey(1);
            add(state);

            _time.Time = 120;
            backend.SetCurrentKey(2);
            for (int j = 0; j < AccessesForAllPositions; j++)
            {
                accesses[i](state);
            }
            Assert.False(
                backend.GetKeys("state", VoidNamespace.Instance).Contains(1),
                $"access {i} of {typeof(TState)} does not clean up");
        }
    }

    /// <summary>Creates a backend with one key group, and a state that is cleaned up for each
    /// access.</summary>
    private ICheckpointableKeyedStateBackend<int> CreateStateWithCleanup<TState, TValue>(
        StateDescriptor<TState, TValue> descriptor,
        int cleanupSize,
        out TState state,
        IKeyedStateHandle? snapshot = null)
        where TState : IState
    {
        ICheckpointableKeyedStateBackend<int> backend =
            CreateKeyedBackend(IntSerializer.Instance, 1, new KeyGroupRange(0, 0), snapshot);
        descriptor.EnableTimeToLive(GetConfBuilder(Ttl).CleanupIncrementally(cleanupSize, false).Build());
        state = GetState(backend, descriptor);
        return backend;
    }

    private sealed class Concatenation : IAggregateFunction<string, string, string>
    {
        public string CreateAccumulator() => "";

        public string Add(string value, string accumulator) => accumulator + value;

        public string GetResult(string accumulator) => accumulator;

        public string Merge(string a, string b) => a + b;
    }

    /// <summary>Not in Java: an access only checks as many positions of the hash table as
    /// configured.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(5)]
    [InlineData(200)]
    public void TestIncrementalCleanupSize(int cleanupSize)
    {
        if (!IncrementalCleanupSupported)
        {
            return;
        }

        const int NumberOfKeys = 20;
        IKeyedStateHandle? snapshot;
        using (ICheckpointableKeyedStateBackend<int> firstBackend = CreateStateWithCleanup(
            new ValueStateDescriptor<string>("state"), cleanupSize, out IValueState<string> firstState))
        {
            _time.Time = 0;
            for (int key = 0; key < NumberOfKeys; key++)
            {
                firstBackend.SetCurrentKey(key);
                firstState.Update("1");
            }
            snapshot = RunSnapshot(firstBackend);
        }

        _time.Time = 120;
        using ICheckpointableKeyedStateBackend<int> backend = CreateStateWithCleanup(
            new ValueStateDescriptor<string>("state"), cleanupSize, out IValueState<string> state, snapshot);
        backend.SetCurrentKey(-1);
        int left = NumberOfKeys;
        for (int i = 0; i <= DefaultCapacity / cleanupSize; i++)
        {
            state.Value();

            // no more than two of these keys are at the same position of the hash table
            Assert.InRange(NumEntries(backend), left - cleanupSize - 1, left);
            left = NumEntries(backend);
        }
        Assert.Equal(0, left);
    }

    /// <summary>Not in Java: single elements of a list, and single values of a map are cleaned up as
    /// well.</summary>
    [Fact]
    public void TestIncrementalCleanupOfElements()
    {
        if (!IncrementalCleanupSupported)
        {
            return;
        }

        CheckCleanupOfElements(
            new ListStateDescriptor<string>("list"),
            (state, element) => state.Add(element),
            state => state.Get()!);
        CheckCleanupOfElements(
            new MapStateDescriptor<string, string>("map"),
            (state, element) => state.Put(element, element),
            state => state.Values());
    }

    private void CheckCleanupOfElements<TState, TValue>(
        StateDescriptor<TState, TValue> descriptor,
        Action<TState, string> add,
        Func<TState, IEnumerable<string>> get)
        where TState : IState
    {
        using ICheckpointableKeyedStateBackend<int> backend =
            CreateStateWithCleanup(descriptor, 5, out TState state);
        backend.SetCurrentKey(1);
        _time.Time = 0;
        add(state, "expired");
        _time.Time = 50;
        add(state, "unexpired");

        _time.Time = 120;
        backend.SetCurrentKey(2);
        for (int i = 0; i < AccessesForAllPositions; i++)
        {
            get(state);
        }

        // what has expired is also gone if the time is set back
        _time.Time = 60;
        backend.SetCurrentKey(1);
        Assert.Equal(["unexpired"], get(state).ToList());
    }

    /// <summary>
    /// The cleanup removes the last entry of a key group, just before the state of another key is added
    /// there.
    ///
    /// <para>Not in Java, whose cleanup then continues in this key group, but looks for its entries in
    /// another one. If some elements of a list have expired, it adds the others there, and the backend has
    /// the same key twice.</para>
    /// </summary>
    [Fact]
    public void TestIncrementalCleanupOfLastEntry()
    {
        if (!IncrementalCleanupSupported)
        {
            return;
        }

        int[] keys = Enumerable.Range(0, 1000)
            .Where(key => KeyGroupRangeAssignment.AssignToKeyGroup(key, NumberOfKeyGroups) == 0)
            .Take(6)
            .ToArray();
        foreach (int first in keys[1..])
        {
            foreach (int second in keys[1..].Where(key => key != first))
            {
                for (int accesses = 0; accesses < AccessesForAllPositions; accesses++)
                {
                    using ICheckpointableKeyedStateBackend<int> backend =
                        CreateKeyedBackend(IntSerializer.Instance);
                    var descriptor = new ListStateDescriptor<int>("list", IntSerializer.Instance);
                    descriptor.EnableTimeToLive(GetConfBuilder(Ttl).CleanupIncrementally(5, false).Build());
                    IListState<int> state = backend.GetPartitionedState(
                        VoidNamespace.Instance, VoidNamespaceSerializer.Instance, descriptor);

                    _time.Time = 0;
                    backend.SetCurrentKey(first);
                    state.Add(1);

                    _time.Time = 200;
                    AccessOtherKey(accesses);
                    backend.SetCurrentKey(second);
                    state.Add(2);
                    _time.Time = 250;
                    state.Add(3);

                    // only the first element of the second key has expired
                    _time.Time = 310;
                    AccessOtherKey(AccessesForAllPositions);
                    Assert.Equal([second], backend.GetKeys("list", VoidNamespace.Instance).ToList());
                    backend.SetCurrentKey(second);
                    Assert.Equal([3], state.Get()!.ToList());

                    void AccessOtherKey(int times)
                    {
                        backend.SetCurrentKey(keys[0]);
                        for (int i = 0; i < times; i++)
                        {
                            state.Get();
                        }
                    }
                }
            }
        }
    }

    private void UpdateKeys(int startKey, int endKey, TtlStateTestContext.TestValue value)
    {
        for (int i = startKey; i < endKey; i++)
        {
            _backend.SetCurrentKey(i.ToString("D"));
            _context.Update(value);
        }
    }

    private void CheckUnexpiredKeys(int startKey, int endKey, TtlStateTestContext.TestValue value)
    {
        for (int i = startKey; i < endKey; i++)
        {
            _backend.SetCurrentKey(i.ToString("D"));
            _context.AssertState(value);
        }
    }

    /// <summary>Checks that the state is not only expired, but cleared.</summary>
    private void CheckExpiredKeys(int startKey, int endKey)
    {
        for (int i = startKey; i < endKey; i++)
        {
            _backend.SetCurrentKey(i.ToString("D"));
        }

        HashSet<string> keys = [.. _backend.GetKeys(_context.Name, _currentNamespace)];
        Assert.DoesNotContain(
            Enumerable.Range(startKey, endKey - startKey), i => keys.Contains(i.ToString("D")));
    }

    private void TriggerMoreIncrementalCleanupByOtherOps()
    {
        // trigger more cleanup by doing something out side of IncCleanupAllKeys
        for (int i = IncCleanupAllKeys; i < IncCleanupAllKeys * 2; i++)
        {
            _backend.SetCurrentKey(i.ToString("D"));
            if (i % 2 == 0)
            {
                _context.AssertState(null);
            }
            else
            {
                _context.Update(Empty);
            }
        }
    }
}

/// <summary>Test suite for heap state TTL with asynchronous snapshotting.</summary>
public class HeapAsyncSnapshotTtlStateTest : TtlStateTestBase
{
    protected override IStateBackend GetStateBackend() => new HashMapStateBackend();

    protected override ICheckpointStorage GetCheckpointStorage() => new JobManagerCheckpointStorage();

    protected override bool IncrementalCleanupSupported => true;
}

/// <summary>Like <see cref="HeapAsyncSnapshotTtlStateTest"/>, but takes savepoints. Not in Java.</summary>
public class HeapSavepointTtlStateTest : HeapAsyncSnapshotTtlStateTest
{
    protected override bool UseSavepoints => true;
}
