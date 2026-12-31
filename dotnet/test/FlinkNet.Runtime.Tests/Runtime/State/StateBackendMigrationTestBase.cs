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

using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.State;
using FlinkNet.Tests.TestUtils.StateMigration;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Runtime.State;

/// <summary>
/// Tests for the <see cref="IKeyedStateBackend{TKey}"/> and <see cref="IOperatorStateBackend"/> as produced
/// by various <see cref="IStateBackend"/>s.
///
/// <para>The tests in this test base focuses on the verification of state serializers usage when they are
/// either compatible or requiring state migration after restoring the state backends.</para>
/// </summary>
public abstract class StateBackendMigrationTestBase : AbstractStateBackendTest
{
    private const string StateName = "test-name";

    private static TestType.V1TestTypeSerializer V1 => new();

    private static TestType.V2TestTypeSerializer V2 => new();

    /// <summary>The test fails if this serializer is used instead of a reconfigured new serializer.</summary>
    private static TestType.ReconfigurationRequiringTestTypeSerializer ReconfigurationRequiring => new();

    private static TestType.IncompatibleTestTypeSerializer Incompatible => new();

    /// <summary>Checks that an action fails because of an incompatible serializer.</summary>
    private static void AssertMigrationFails(Action action)
    {
        var exception = Assert.ThrowsAny<Exception>(action);
        Assert.IsType<StateMigrationException>(
            exception as StateMigrationException ?? exception.InnerException);
    }

    private static TState GetStateWithCustomNamespace<TState, TValue>(
        IKeyedStateBackend<int> backend, StateDescriptor<TState, TValue> descriptor)
        where TState : IState =>
        backend.GetPartitionedState(VoidNamespace.Instance, new CustomVoidNamespaceSerializer(), descriptor);

    // -------------------------------------------------------------------------------
    //  Tests for keyed ValueState
    // -------------------------------------------------------------------------------

    [Fact]
    public void TestKeyedValueStateMigration() => CheckKeyedValueStateUpgrade(V2);

    [Fact]
    public void TestKeyedValueStateSerializerReconfiguration() =>
        CheckKeyedValueStateUpgrade(ReconfigurationRequiring);

    [Fact]
    public void TestKeyedValueStateRegistrationFailsIfNewStateSerializerIsIncompatible() =>
        AssertMigrationFails(() => CheckKeyedValueStateUpgrade(Incompatible));

    private void CheckKeyedValueStateUpgrade(
        TypeSerializer<TestType> newSerializer,
        StateTtlConfig? oldTtl = null,
        StateTtlConfig? newTtl = null) =>
        CheckKeyedStateUpgrade(
            () => WithTtl(new ValueStateDescriptor<TestType>(StateName, V1), oldTtl),
            () => WithTtl(new ValueStateDescriptor<TestType>(StateName, newSerializer), newTtl),
            (state, elements) => state.Update(elements[0]),
            state => state.Value() is { } value ? [value] : []);

    private static StateDescriptor<TState, TValue> WithTtl<TState, TValue>(
        StateDescriptor<TState, TValue> descriptor, StateTtlConfig? ttlConfig)
        where TState : IState
    {
        if (ttlConfig is not null)
        {
            descriptor.EnableTimeToLive(ttlConfig);
        }

        return descriptor;
    }

    /// <summary>Writes state, restores it with another serializer, and checks that reading and writing it
    /// works. Not in Java: also restores a second snapshot.</summary>
    /// <param name="initialAccessDescriptor">Creates a descriptor to access the state at first.</param>
    /// <param name="newAccessDescriptor">Creates a descriptor to access the restored state.</param>
    /// <param name="update">Adds elements, or replaces the old one.</param>
    /// <param name="get">Returns the elements.</param>
    private void CheckKeyedStateUpgrade<TState, TValue>(
        Func<StateDescriptor<TState, TValue>> initialAccessDescriptor,
        Func<StateDescriptor<TState, TValue>> newAccessDescriptor,
        Action<TState, TestType[]> update,
        Func<TState, IEnumerable<TestType>> get)
        where TState : IState
    {
        TestType[][] elements =
        [
            [new("key-1", 1), new("key-1", 2), new("key-1", 3)],
            [new("key-2", 1)],
            [new("key-3", 1), new("key-3", 2)],
        ];
        List<TestType>[] expected = new List<TestType>[elements.Length];
        IKeyedStateHandle snapshot;
        using (ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance))
        {
            TState state = GetStateWithCustomNamespace(backend, initialAccessDescriptor());
            for (int key = 0; key < elements.Length; key++)
            {
                backend.SetCurrentKey(key);
                update(state, elements[key]);
                expected[key] = [.. get(state)];
            }

            snapshot = RunSnapshot(backend)!;
        }

        for (int i = 0; i < 2; i++)
        {
            using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(
                IntSerializer.Instance, snapshot);
            TState state = GetStateWithCustomNamespace(backend, newAccessDescriptor());

            // make sure that reading and writing each key state works with the new serializer
            for (int key = 0; key < elements.Length; key++)
            {
                backend.SetCurrentKey(key);
                Assert.Equal(expected[key], get(state));
                update(state, [new TestType("new-key-" + key, i)]);
                expected[key] = [.. get(state)];
                Assert.Contains(new TestType("new-key-" + key, i), expected[key]);
            }

            // do another snapshot to verify the snapshot logic after migration
            snapshot.DiscardState();
            snapshot = RunSnapshot(backend)!;
        }
    }

    // -------------------------------------------------------------------------------
    //  Tests for keyed ListState
    // -------------------------------------------------------------------------------

    [Fact]
    public void TestKeyedListStateMigration() => CheckKeyedListStateUpgrade(V2);

    [Fact]
    public void TestKeyedListStateSerializerReconfiguration() =>
        CheckKeyedListStateUpgrade(ReconfigurationRequiring);

    [Fact]
    public void TestKeyedListStateRegistrationFailsIfNewStateSerializerIsIncompatible() =>
        AssertMigrationFails(() => CheckKeyedListStateUpgrade(Incompatible));

    private void CheckKeyedListStateUpgrade(
        TypeSerializer<TestType> newSerializer,
        StateTtlConfig? oldTtl = null,
        StateTtlConfig? newTtl = null) =>
        CheckKeyedStateUpgrade(
            () => WithTtl(new ListStateDescriptor<TestType>(StateName, V1), oldTtl),
            () => WithTtl(new ListStateDescriptor<TestType>(StateName, newSerializer), newTtl),
            (state, elements) => state.AddAll(elements),
            state => state.Get() ?? []);

    // -------------------------------------------------------------------------------
    //  Tests for keyed MapState
    // -------------------------------------------------------------------------------

    [Fact]
    public void TestKeyedMapStateAsIs() => CheckKeyedMapStateUpgrade(V1);

    [Fact]
    public void TestKeyedMapStateStateMigration() => CheckKeyedMapStateUpgrade(V2);

    [Fact]
    public void TestKeyedMapStateSerializerReconfiguration() =>
        CheckKeyedMapStateUpgrade(ReconfigurationRequiring);

    [Fact]
    public void TestKeyedMapStateRegistrationFailsIfNewStateSerializerIsIncompatible() =>
        AssertMigrationFails(() => CheckKeyedMapStateUpgrade(Incompatible));

    private void CheckKeyedMapStateUpgrade(
        TypeSerializer<TestType> newSerializer,
        StateTtlConfig? oldTtl = null,
        StateTtlConfig? newTtl = null) =>
        CheckKeyedStateUpgrade(
            () => WithTtl(
                new MapStateDescriptor<int, TestType>(StateName, IntSerializer.Instance, V1), oldTtl),
            () => WithTtl(
                new MapStateDescriptor<int, TestType>(
                    StateName, IntSerializer.Instance, newSerializer), newTtl),
            (state, elements) => Array.ForEach(elements, element => state.Put(element.Value, element)),
            state => state.Entries().OrderBy(entry => entry.Key).Select(entry => entry.Value));

    /// <summary>Not in Java: the keys of a map can't get a new schema.</summary>
    [Fact]
    public void TestKeyedMapStateRegistrationFailsIfNewKeySerializerRequiresMigration()
    {
        void Check(TypeSerializer<TestType> newSerializer) => CheckKeyedStateUpgrade(
            () => new MapStateDescriptor<TestType, int>(StateName, V1, IntSerializer.Instance),
            () => new MapStateDescriptor<TestType, int>(StateName, newSerializer, IntSerializer.Instance),
            (state, elements) => Array.ForEach(elements, element => state.Put(element, element.Value)),
            state => state.Keys().OrderBy(key => key.Value));

        Check(V1);
        Check(ReconfigurationRequiring);
        Check(V2);
        AssertMigrationFails(() => Check(Incompatible));
    }

    // -------------------------------------------------------------------------------
    //  Tests for keyed priority queue state
    // -------------------------------------------------------------------------------

    [Fact]
    public void TestPriorityQueueStateCreationFailsIfNewSerializerIsNotCompatible() =>
        AssertMigrationFails(() => CheckPriorityQueueUpgrade(Incompatible));

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestPriorityQueueStateMigration()
    {
        CheckPriorityQueueUpgrade(V1);
        CheckPriorityQueueUpgrade(V2);
    }

    /// <summary>Not in Java, which uses the serializer that should have been replaced.</summary>
    [Fact]
    public void TestPriorityQueueStateCreationSucceedsIfNewSerializerRequiresReconfiguration() =>
        CheckPriorityQueueUpgrade(ReconfigurationRequiring);

    private void CheckPriorityQueueUpgrade(TypeSerializer<TestType> newSerializer)
    {
        TestType[] elements = [new("key-1", 123), new("key-2", 346), new("key-1", 777)];
        IKeyedStateHandle snapshot;
        using (ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance))
        {
            backend.Create("testPriorityQueue", V1).AddAll(elements);
            snapshot = RunSnapshot(backend)!;
        }

        for (int i = 0; i < 2; i++)
        {
            using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(
                IntSerializer.Instance, snapshot);
            IKeyGroupedInternalPriorityQueue<TestType> queue = backend.Create(
                "testPriorityQueue", newSerializer);
            Assert.Equal(elements, queue.OrderBy(element => element.Value));
            snapshot = RunSnapshot(backend)!;
        }
    }

    // -------------------------------------------------------------------------------
    //  Tests for key serializer in keyed state backends
    // -------------------------------------------------------------------------------

    [Fact]
    public void TestStateBackendRestoreFailsIfNewKeySerializerRequiresMigration() =>
        AssertMigrationFails(() => CheckKeySerializerUpgrade(V2));

    [Fact]
    public void TestStateBackendRestoreSucceedsIfNewKeySerializerRequiresReconfiguration() =>
        CheckKeySerializerUpgrade(ReconfigurationRequiring);

    [Fact]
    public void TestStateBackendRestoreFailsIfNewKeySerializerIsIncompatible() =>
        AssertMigrationFails(() => CheckKeySerializerUpgrade(Incompatible));

    private void CheckKeySerializerUpgrade(TypeSerializer<TestType> newKeySerializer)
    {
        TestType[] keys = [new("foo", 123), new("bar", 456)];
        IKeyedStateHandle snapshot;
        using (ICheckpointableKeyedStateBackend<TestType> backend = CreateKeyedBackend(V1))
        {
            IValueState<int> state = GetState(backend, new ValueStateDescriptor<int>(StateName));
            for (int i = 0; i < keys.Length; i++)
            {
                backend.SetCurrentKey(keys[i]);
                state.Update(i + 1);
            }

            snapshot = RunSnapshot(backend)!;
        }

        for (int n = 0; n < 2; n++)
        {
            using ICheckpointableKeyedStateBackend<TestType> backend = CreateKeyedBackend(
                newKeySerializer, snapshot);
            IValueState<int> state = GetState(backend, new ValueStateDescriptor<int>(StateName));

            // access and check previous state
            for (int i = 0; i < keys.Length; i++)
            {
                backend.SetCurrentKey(keys[i]);
                Assert.Equal(i + 1, state.Value());
            }

            // do another snapshot to verify the snapshot logic after migration
            snapshot = RunSnapshot(backend)!;
        }
    }

    // -------------------------------------------------------------------------------
    //  Tests for namespace serializer in keyed state backends
    // -------------------------------------------------------------------------------

    [Fact]
    public void TestKeyedStateRegistrationFailsIfNewNamespaceSerializerRequiresMigration() =>
        AssertMigrationFails(() => CheckNamespaceSerializerUpgrade(V2));

    [Fact]
    public void TestKeyedStateRegistrationSucceedsIfNewNamespaceSerializerRequiresReconfiguration() =>
        CheckNamespaceSerializerUpgrade(ReconfigurationRequiring);

    [Fact]
    public void TestKeyedStateRegistrationFailsIfNewNamespaceSerializerIsIncompatible() =>
        AssertMigrationFails(() => CheckNamespaceSerializerUpgrade(Incompatible));

    private void CheckNamespaceSerializerUpgrade(TypeSerializer<TestType> newNamespaceSerializerAfterRestore)
    {
        var ns = new TestType("namespace", 123);
        IKeyedStateHandle snapshot;
        using (ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance))
        {
            IValueState<int> state = backend.GetPartitionedState(
                ns, V1, new ValueStateDescriptor<int>(StateName));
            backend.SetCurrentKey(1);
            state.Update(10);
            backend.SetCurrentKey(5);
            state.Update(50);
            snapshot = RunSnapshot(backend)!;
        }

        for (int i = 0; i < 2; i++)
        {
            using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(
                IntSerializer.Instance, snapshot);
            IValueState<int> state = backend.GetPartitionedState(
                ns, newNamespaceSerializerAfterRestore, new ValueStateDescriptor<int>(StateName));

            // access and check previous state
            backend.SetCurrentKey(1);
            Assert.Equal(10, state.Value());
            state.Update(10);
            backend.SetCurrentKey(5);
            Assert.Equal(50, state.Value());

            // do another snapshot to verify the snapshot logic after migration
            snapshot = RunSnapshot(backend)!;
        }
    }

    // -------------------------------------------------------------------------------
    //  Operator state backend list state tests
    // -------------------------------------------------------------------------------

    [Fact]
    public void TestOperatorParitionableListStateMigration() =>
        CheckOperatorListStateUpgrade(V2, union: false);

    [Fact]
    public void TestOperatorParitionableListStateSerializerReconfiguration() =>
        CheckOperatorListStateUpgrade(ReconfigurationRequiring, union: false);

    [Fact]
    public void TestOperatorParitionableListStateRegistrationFailsIfNewSerializerIsIncompatible() =>
        AssertMigrationFails(() => CheckOperatorListStateUpgrade(Incompatible, union: false));

    [Fact]
    public void TestOperatorUnionListStateMigration() => CheckOperatorListStateUpgrade(V2, union: true);

    [Fact]
    public void TestOperatorUnionListStateSerializerReconfiguration() =>
        CheckOperatorListStateUpgrade(ReconfigurationRequiring, union: true);

    [Fact]
    public void TestOperatorUnionListStateRegistrationFailsIfNewSerializerIsIncompatible() =>
        AssertMigrationFails(() => CheckOperatorListStateUpgrade(Incompatible, union: true));

    private void CheckOperatorListStateUpgrade(TypeSerializer<TestType> newSerializer, bool union)
    {
        List<TestType> elements = [new("foo", 13), new("bar", 278)];
        IOperatorStateHandle snapshot;
        using (IOperatorStateBackend backend = CreateOperatorStateBackend())
        {
            GetListState(backend, V1).AddAll(elements);
            snapshot = RunSnapshot(backend)!;
        }

        for (int i = 0; i < 2; i++)
        {
            using IOperatorStateBackend backend = CreateOperatorStateBackend(snapshot);
            IListState<TestType> state = GetListState(backend, newSerializer);

            // the state backend should have decided whether or not it needs to perform state migration;
            // make sure that reading and writing each state partition works with the new serializer
            AssertUsesSerializer(
                newSerializer,
                ((PartitionableListState<TestType>)state).StateMetaInfo.PartitionStateSerializer);
            Assert.Equal(elements, state.Get());
            elements.Add(new TestType("new-entry", i));
            state.Add(elements[^1]);
            snapshot = RunSnapshot(backend)!;
        }

        IListState<TestType> GetListState(IOperatorStateBackend backend, TypeSerializer<TestType> serializer)
        {
            var descriptor = new ListStateDescriptor<TestType>("list-state", serializer);
            return union ? backend.GetUnionListState(descriptor) : backend.GetListState(descriptor);
        }
    }

    /// <summary>Checks which serializer is used for new state, after the restored state was read with a
    /// <see cref="TestType.V1TestTypeSerializer"/>.</summary>
    private static void AssertUsesSerializer(
        TypeSerializer<TestType> newSerializer, TypeSerializer<TestType> actual)
    {
        StateSerializerProvider<TestType> provider =
            StateSerializerProvider.FromPreviousSerializerSnapshot(V1.SnapshotConfiguration());
        provider.RegisterNewSerializerForRestoredState(newSerializer);
        Assert.IsType(provider.CurrentSchemaSerializer().GetType(), actual);
    }

    // -------------------------------------------------------------------------------
    //  Operator state backend broadcast state tests
    // -------------------------------------------------------------------------------

    [Fact]
    public void TestBroadcastStateValueMigration() => CheckBroadcastStateValueUpgrade(V2);

    [Fact]
    public void TestBroadcastStateKeyMigration() => CheckBroadcastStateKeyUpgrade(V2);

    [Fact]
    public void TestBroadcastStateValueSerializerReconfiguration() =>
        CheckBroadcastStateValueUpgrade(ReconfigurationRequiring);

    [Fact]
    public void TestBroadcastStateKeySerializerReconfiguration() =>
        CheckBroadcastStateKeyUpgrade(ReconfigurationRequiring);

    [Fact]
    public void TestBroadcastStateRegistrationFailsIfNewValueSerializerIsIncompatible() =>
        AssertMigrationFails(() => CheckBroadcastStateValueUpgrade(Incompatible));

    [Fact]
    public void TestBroadcastStateRegistrationFailsIfNewKeySerializerIsIncompatible() =>
        AssertMigrationFails(() => CheckBroadcastStateKeyUpgrade(Incompatible));

    private void CheckBroadcastStateValueUpgrade(TypeSerializer<TestType> newSerializer) =>
        CheckBroadcastStateUpgrade(
            new() { [3] = new TestType("foo", 13), [5] = new TestType("bar", 278) },
            serializer => new MapStateDescriptor<int, TestType>(
                "broadcast", IntSerializer.Instance, serializer),
            newSerializer,
            metaInfo => metaInfo.ValueSerializer);

    private void CheckBroadcastStateKeyUpgrade(TypeSerializer<TestType> newSerializer) =>
        CheckBroadcastStateUpgrade(
            new() { [new TestType("foo", 13)] = 3, [new TestType("bar", 278)] = 5 },
            serializer => new MapStateDescriptor<TestType, int>(
                "broadcast", serializer, IntSerializer.Instance),
            newSerializer,
            metaInfo => metaInfo.KeySerializer);

    private void CheckBroadcastStateUpgrade<TKey, TValue>(
        Dictionary<TKey, TValue> entries,
        Func<TypeSerializer<TestType>, MapStateDescriptor<TKey, TValue>> getDescriptor,
        TypeSerializer<TestType> newSerializer,
        Func<RegisteredBroadcastStateBackendMetaInfo<TKey, TValue>, TypeSerializer<TestType>> getSerializer)
        where TKey : notnull
    {
        IOperatorStateHandle snapshot;
        using (IOperatorStateBackend backend = CreateOperatorStateBackend())
        {
            backend.GetBroadcastState(getDescriptor(V1)).PutAll(entries);
            snapshot = RunSnapshot(backend)!;
        }

        for (int i = 0; i < 2; i++)
        {
            using IOperatorStateBackend backend = CreateOperatorStateBackend(snapshot);
            IBroadcastState<TKey, TValue> state = backend.GetBroadcastState(getDescriptor(newSerializer));

            // the state backend should have decided whether or not it needs to perform state migration;
            // make sure that reading and writing each broadcast entry works with the new serializer
            AssertUsesSerializer(
                newSerializer, getSerializer(((HeapBroadcastState<TKey, TValue>)state).StateMetaInfo));
            Assert.Equal(entries, state.Entries().ToDictionary(entry => entry.Key, entry => entry.Value));
            TKey key = entries.Keys.First();
            Assert.Equal(entries[key], state.Get(key));
            state.Remove(key);
            entries.Remove(key);
            state.Put(key, entries.Values.First());
            entries.Add(key, entries.Values.First());
            snapshot = RunSnapshot(backend)!;
        }
    }

    // -------------------------------------------------------------------------------
    //  Time-to-live
    // -------------------------------------------------------------------------------

    private static StateTtlConfig Ttl(int days) => StateTtlConfig.NewBuilder(TimeSpan.FromDays(days)).Build();

    [Fact]
    public void TestStateMigrationAfterChangingTTL()
    {
        CheckKeyedValueStateUpgrade(V2, Ttl(1), Ttl(2));

        // Not in Java
        CheckKeyedListStateUpgrade(V2, Ttl(1), Ttl(2));
        CheckKeyedMapStateUpgrade(V2, Ttl(1), Ttl(2));
        CheckKeyedValueStateUpgrade(ReconfigurationRequiring, Ttl(1), Ttl(2));
        AssertMigrationFails(() => CheckKeyedValueStateUpgrade(Incompatible, Ttl(1), Ttl(2)));
    }

    [Fact]
    public void TestStateMigrationAfterChangingTTLFromDisablingToEnabling()
    {
        CheckKeyedValueStateUpgrade(V2, newTtl: Ttl(1));
        CheckKeyedListStateUpgrade(V2, newTtl: Ttl(1));
        CheckKeyedMapStateUpgrade(V2, newTtl: Ttl(1));

        // Not in Java
        CheckKeyedValueStateUpgrade(V1, newTtl: Ttl(1));
        AssertMigrationFails(() => CheckKeyedValueStateUpgrade(Incompatible, newTtl: Ttl(1)));
    }

    [Fact]
    public void TestStateMigrationAfterChangingTTLFromEnablingToDisabling()
    {
        CheckKeyedValueStateUpgrade(V2, Ttl(1));
        CheckKeyedListStateUpgrade(V2, Ttl(1));
        CheckKeyedMapStateUpgrade(V2, Ttl(1));

        // Not in Java
        CheckKeyedValueStateUpgrade(V1, Ttl(1));
        AssertMigrationFails(() => CheckKeyedValueStateUpgrade(Incompatible, Ttl(1)));
    }

    // -------------------------------------------------------------------------------
    //  Test types, serializers, and serializer snapshots
    // -------------------------------------------------------------------------------

    public sealed class CustomVoidNamespaceSerializer : TypeSerializer<VoidNamespace>
    {
        private readonly VoidNamespaceSerializer _serializer = VoidNamespaceSerializer.Instance;

        public override bool IsImmutableType => true;

        public override int Length => 0;

        public override VoidNamespace CreateInstance() => VoidNamespace.Instance;

        public override VoidNamespace Copy(VoidNamespace from) => from;

        public override VoidNamespace Copy(VoidNamespace from, VoidNamespace reuse) => from;

        public override void Serialize(VoidNamespace record, IDataOutputView target) =>
            _serializer.Serialize(record, target);

        public override VoidNamespace Deserialize(IDataInputView source) => _serializer.Deserialize(source);

        public override VoidNamespace Deserialize(VoidNamespace reuse, IDataInputView source) =>
            Deserialize(source);

        public override void Copy(IDataInputView source, IDataOutputView target) =>
            _serializer.Copy(source, target);

        public override TypeSerializer<VoidNamespace> Duplicate() => this;

        public override bool Equals(object? obj) => obj is CustomVoidNamespaceSerializer;

        public override int GetHashCode() => GetType().GetHashCode();

        public override TypeSerializerSnapshot<VoidNamespace> SnapshotConfiguration() =>
            new CustomVoidNamespaceSerializerSnapshot();
    }

    public sealed class CustomVoidNamespaceSerializerSnapshot : TypeSerializerSnapshot<VoidNamespace>
    {
        public override int CurrentVersion => 0;

        public override TypeSerializer<VoidNamespace> RestoreSerializer() =>
            new CustomVoidNamespaceSerializer();

        public override TypeSerializerSchemaCompatibility<VoidNamespace> ResolveSchemaCompatibility(
            TypeSerializerSnapshot<VoidNamespace> oldSerializerSnapshot) =>
            TypeSerializerSchemaCompatibility<VoidNamespace>.CompatibleAsIs();

        public override void WriteSnapshot(IDataOutputView output)
        {
        }

        public override void ReadSnapshot(int readVersion, IDataInputView input)
        {
        }
    }
}
