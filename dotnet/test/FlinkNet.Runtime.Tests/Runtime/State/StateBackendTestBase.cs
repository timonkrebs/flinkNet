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

using FlinkNet.Api.Common;
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Core.Fs;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Internal;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Tests.TestUtils.StateMigration;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Runtime.State;

/// <summary>
/// Tests for the <see cref="IKeyedStateBackend{TKey}"/> as produced by various <see cref="IStateBackend"/>s.
///
/// <para>PORT NOTE: Java also tests metrics about the latency and size of state, state that others can query,
/// and Kryo serializers, which don't exist in the port. The port has no default values of state.</para>
/// </summary>
public abstract class StateBackendTestBase : AbstractStateBackendTest
{
    private static readonly VoidNamespace Void = VoidNamespace.Instance;
    private static readonly VoidNamespaceSerializer VoidSerializer = VoidNamespaceSerializer.Instance;

    protected virtual bool IsSafeToReuseKVState => false;

    private static int CurrentKeyGroup<TKey>(IKeyedStateBackend<TKey> backend) =>
        ((AbstractKeyedStateBackend<TKey>)backend).CurrentKeyGroupIndex;

    [Fact]
    public void TestIsSafeToReuseState()
    {
        using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance);
        Assert.Equal(IsSafeToReuseKVState, backend.IsSafeToReuseKVState);
    }

    // ------------------------------------------------------------------------
    //  priority queues
    // ------------------------------------------------------------------------

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestKeyGroupedInternalPriorityQueue(bool addAll)
    {
        using ICheckpointableKeyedStateBackend<string> backend = CreateKeyedBackend(
            StringSerializer.Instance);
        IKeyGroupedInternalPriorityQueue<TestType> priorityQueue =
            backend.Create("key-grouped-priority-queue", new TestType.V1TestTypeSerializer());

        var elementA42 = new TestType("a", 42);
        var elementA44 = new TestType("a", 44);
        var elementB1 = new TestType("b", 1);
        var elementB3 = new TestType("b", 3);

        TestType[] elements = [elementA44, elementB1, elementB1, elementB3, elementA42];

        if (addAll)
        {
            priorityQueue.AddAll(elements);
        }
        else
        {
            Assert.True(priorityQueue.Add(elements[0]));
            Assert.True(priorityQueue.Add(elements[1]));
            Assert.False(priorityQueue.Add(elements[2]));
            Assert.False(priorityQueue.Add(elements[3]));
            Assert.False(priorityQueue.Add(elements[4]));
        }

        Assert.False(priorityQueue.IsEmpty);
        Assert.Equal([elementA42, elementA44], SortedByValue(priorityQueue.GetSubsetForKeyGroup(1)));
        Assert.Equal([elementB1, elementB3], SortedByValue(priorityQueue.GetSubsetForKeyGroup(8)));

        Assert.Equal(elementB1, priorityQueue.Peek());
        Assert.Equal(elementB1, priorityQueue.Poll());
        Assert.Equal(elementB3, priorityQueue.Peek());

        Assert.Equal([elementB3, elementA42, elementA44], SortedByValue(priorityQueue));

        Assert.Equal(3, priorityQueue.Count);

        Assert.False(priorityQueue.Remove(elementB1));
        Assert.True(priorityQueue.Remove(elementB3));
        Assert.Equal(elementA42, priorityQueue.Peek());
    }

    private static IEnumerable<TestType> SortedByValue(IEnumerable<TestType> elements) =>
        elements.OrderBy(element => element.Value);

    /// <summary>Not in Java: a snapshot contains the priority queues, which are restored before they are
    /// used.</summary>
    [Fact]
    public void TestRestorePriorityQueue()
    {
        TestType[] elements = [new("a", 3), new("b", 1), new("c", 2)];
        IKeyedStateHandle? snapshot;
        using (ICheckpointableKeyedStateBackend<string> backend = CreateKeyedBackend(
            StringSerializer.Instance))
        {
            backend.Create("queue", new TestType.V1TestTypeSerializer()).AddAll(elements);
            snapshot = RunSnapshot(backend);
        }

        // take another snapshot without accessing the queue
        using (ICheckpointableKeyedStateBackend<string> backend =
            CreateKeyedBackend(StringSerializer.Instance, snapshot))
        {
            snapshot = RunSnapshot(backend);
        }

        using (ICheckpointableKeyedStateBackend<string> backend =
            CreateKeyedBackend(StringSerializer.Instance, snapshot))
        {
            IKeyGroupedInternalPriorityQueue<TestType> queue =
                backend.Create("queue", new TestType.V1TestTypeSerializer());
            Assert.Equal(
                elements.OrderBy(element => element.Value), [queue.Poll(), queue.Poll(), queue.Poll()]);
            Assert.Null(queue.Poll());
        }
    }

    // ------------------------------------------------------------------------
    //  keys
    // ------------------------------------------------------------------------

    [Fact]
    public void TestGetKeys()
    {
        const int Count = 1000;
        const string StateName = "get-keys-test";
        using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance);
        var descriptor = new ValueStateDescriptor<int>(StateName, IntSerializer.Instance);

        IValueState<int> state = backend.GetPartitionedState("ns1", StringSerializer.Instance, descriptor);
        for (int key = 0; key < Count; key++)
        {
            backend.SetCurrentKey(key);
            state.Update(key * 2);
        }

        state = backend.GetPartitionedState("ns2", StringSerializer.Instance, descriptor);
        for (int key = Count; key < 2 * Count; key++)
        {
            backend.SetCurrentKey(key);
            state.Update(key * 2);
        }

        Assert.Equal(Enumerable.Range(0, Count), backend.GetKeys(StateName, "ns1").Order());
        Assert.Equal(Enumerable.Range(Count, Count), backend.GetKeys(StateName, "ns2").Order());

        // Not in Java
        Assert.Empty(backend.GetKeys(StateName, "ns3"));
        Assert.Empty(backend.GetKeys("other", "ns1"));
    }

    /// <summary>Not in Java: the keys of several states, each of them once.</summary>
    [Fact]
    public void TestGetKeysOfSeveralStates()
    {
        using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance);
        IValueState<int> value = GetState(backend, new ValueStateDescriptor<int>("value"));
        IListState<int> list = GetState(backend, new ListStateDescriptor<int>("list"));
        for (int key = 0; key < 100; key++)
        {
            backend.SetCurrentKey(key);
            if (key < 60)
            {
                value.Update(key);
            }

            if (key >= 40)
            {
                list.Add(key);
            }
        }

        Assert.Equal(Enumerable.Range(0, 100), backend.GetKeys(["value", "list", "other"], Void).Order());
        Assert.Equal(Enumerable.Range(40, 60), backend.GetKeys(["list"], Void).Order());
    }

    [Fact]
    public void TestGetKeysAndNamespaces()
    {
        const int Count = 1000;
        const string StateName = "get-keys-test";
        string[] namespaces = ["ns1", "ns2"];
        IEnumerable<(int Key, string Namespace)> expected =
            from ns in namespaces from key in Enumerable.Range(0, Count) select (key, ns);

        IKeyedStateHandle? snapshot;
        using (ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance))
        {
            var state = (IInternalValueState<int, string, int>)backend.CreateOrUpdateInternalState(
                StringSerializer.Instance, new ValueStateDescriptor<int>(StateName, IntSerializer.Instance));
            for (int key = 0; key < Count; key++)
            {
                backend.SetCurrentKey(key);
                foreach (string ns in namespaces)
                {
                    state.SetCurrentNamespace(ns);
                    state.Update(key * 2);
                }
            }

            Assert.Equal(expected, GetSortedKeysAndNamespaces(backend));
            snapshot = RunSnapshot(backend);
        }

        using (ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(
            IntSerializer.Instance, snapshot))
        {
            Assert.Equal(expected, GetSortedKeysAndNamespaces(backend));
        }

        static IEnumerable<(int Key, string Namespace)> GetSortedKeysAndNamespaces(
            IKeyedStateBackend<int> backend) =>
            backend.GetKeysAndNamespaces<string>(StateName).OrderBy(e => e.Namespace, StringComparer.Ordinal)
                .ThenBy(e => e.Key);
    }

    // ------------------------------------------------------------------------
    //  value state
    // ------------------------------------------------------------------------

    [Fact]
    public void TestPojoRestoreResilienceWithDifferentRegistrationOrder()
    {
        TypeInformation<TestPojo> pojoType = TypeInformation.Of<TestPojo>();
        var descriptor = new ValueStateDescriptor<TestPojo>("id", pojoType);

        // register A first then B
        ExecutionConfig = NewConfig(typeof(TestNestedPojoClassA), typeof(TestNestedPojoClassB));

        // make sure that we are in fact using the PojoSerializer
        Assert.IsType<PojoSerializer<TestPojo>>(pojoType.CreateSerializer(ExecutionConfig.SerializerConfig));

        IKeyedStateHandle? snapshot;
        TestPojo[] values =
        [
            new()
            {
                StrField = "u1", IntField = 1,
                FieldA = new() { IntField = 2 },
                FieldB = new() { StrField = "foo" },
            },
            new()
            {
                StrField = "u2", IntField = 2,
                FieldA = new() { IntField = 5 },
                FieldB = new() { StrField = "bar" },
            },
        ];
        using (ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance))
        {
            IValueState<TestPojo> state = GetState(backend, descriptor);
            for (int key = 0; key < values.Length; key++)
            {
                backend.SetCurrentKey(key);
                state.Update(values[key]);
            }

            snapshot = RunSnapshot(backend);
        }

        // restore snapshot, with a different registration order in the configuration
        ExecutionConfig = NewConfig(typeof(TestNestedPojoClassB), typeof(TestNestedPojoClassA));
        using (ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(
            IntSerializer.Instance, snapshot))
        {
            // re-initialize to ensure that we create the PojoSerializer from scratch
            IValueState<TestPojo> state = GetState(
                backend, new ValueStateDescriptor<TestPojo>("id", pojoType));
            for (int key = 0; key < values.Length; key++)
            {
                backend.SetCurrentKey(key);
                Assert.Equal(values[key], state.Value());
            }

            state.Update(values[0]);
            RunSnapshot(backend);
        }

        static ExecutionConfig NewConfig(params Type[] pojoTypes)
        {
            var config = new ExecutionConfig();
            foreach (Type type in pojoTypes)
            {
                ((SerializerConfigImpl)config.SerializerConfig).RegisterPojoType(type);
            }

            return config;
        }
    }

    [Fact]
    public void TestValueState()
    {
        var descriptor = new ValueStateDescriptor<string>("id");
        IKeyedStateHandle snapshot1, snapshot2;
        using (ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance))
        {
            IValueState<string> state = GetState(backend, descriptor);

            // some modifications to the state
            backend.SetCurrentKey(1);
            Assert.Null(state.Value());
            state.Update("1");
            backend.SetCurrentKey(2);
            Assert.Null(state.Value());
            state.Update("2");
            backend.SetCurrentKey(1);
            Assert.Equal("1", state.Value());

            // draw a snapshot
            snapshot1 = RunSnapshot(backend)!;

            // make some more modifications
            for (int key = 1; key <= 3; key++)
            {
                backend.SetCurrentKey(key);
                state.Update("u" + key);
            }

            // draw another snapshot
            snapshot2 = RunSnapshot(backend)!;

            // validate the original state
            Check(backend, "u1", "u2", "u3");
        }

        using (ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(
            IntSerializer.Instance, snapshot1))
        {
            snapshot1.DiscardState();
            Check(backend, "1", "2", null);
        }

        using (ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(
            IntSerializer.Instance, snapshot2))
        {
            snapshot2.DiscardState();
            Check(backend, "u1", "u2", "u3");
        }

        void Check(IKeyedStateBackend<int> backend, params string?[] expected) =>
            CheckKeys(backend, GetState(backend, descriptor), state => state.Value(), expected);
    }

    /// <summary>Checks the state of the keys 1, 2, and so on.</summary>
    private static void CheckKeys<TState, T>(
        IKeyedStateBackend<int> backend, TState state, Func<TState, T> getValue, params T[] expected)
    {
        for (int i = 0; i < expected.Length; i++)
        {
            backend.SetCurrentKey(i + 1);
            Assert.Equal(expected[i], getValue(state));
        }
    }

    [Fact]
    public void TestValueStateWorkWithTtl()
    {
        using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance);
        var descriptor = new ValueStateDescriptor<MutableLong>("id");
        descriptor.EnableTimeToLive(StateTtlConfig.NewBuilder(TimeSpan.FromHours(1)).Build());
        IValueState<MutableLong> state = GetState(backend, descriptor);
        backend.SetCurrentKey(1);
        state.Update(new MutableLong { Value = 5 });
        Assert.Equal(5, state.Value()!.Value);
    }

    [Fact]
    public void TestMultipleValueStates()
    {
        var descriptor1 = new ValueStateDescriptor<string>("a-string", StringSerializer.Instance);
        var descriptor2 = new ValueStateDescriptor<int?>("an-integer");
        IKeyedStateHandle snapshot;
        using (ICheckpointableKeyedStateBackend<int> backend =
            CreateKeyedBackend(IntSerializer.Instance, 1, new KeyGroupRange(0, 0)))
        {
            IValueState<string> state1 = GetState(backend, descriptor1);
            IValueState<int?> state2 = GetState(backend, descriptor2);

            // some modifications to the state
            backend.SetCurrentKey(1);
            Assert.Null(state1.Value());
            Assert.Null(state2.Value());
            state1.Update("1");

            // state2 should still have nothing
            Assert.Equal("1", state1.Value());
            Assert.Null(state2.Value());
            state2.Update(13);

            // both have some state now
            Assert.Equal("1", state1.Value());
            Assert.Equal(13, state2.Value());
            snapshot = RunSnapshot(backend)!;
        }

        using (ICheckpointableKeyedStateBackend<int> backend =
            CreateKeyedBackend(IntSerializer.Instance, 1, new KeyGroupRange(0, 0), snapshot))
        {
            snapshot.DiscardState();
            backend.SetCurrentKey(1);

            // verify that they are still the same
            Assert.Equal("1", GetState(backend, descriptor1).Value());
            Assert.Equal(13, GetState(backend, descriptor2).Value());
        }
    }

    /// <summary>This test verifies that passing null to <see cref="IValueState{T}.Update"/> acts the same as
    /// <see cref="IState.Clear"/>.</summary>
    [Fact]
    public void TestValueStateNullUpdate()
    {
        // precondition: the serializer must fail on a null value. this way the test would fail
        // later if null values where actually stored in the state instead of acting as clear()
        var serializer = new NullUnsafeTypeSerializer();
        Assert.Throws<ArgumentNullException>(() => serializer.Serialize(null!, new DataOutputSerializer(16)));

        var descriptor = new ValueStateDescriptor<string>("id", serializer);
        IKeyedStateHandle? snapshot;
        using (ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance))
        {
            IValueState<string> state = GetState(backend, descriptor);
            backend.SetCurrentKey(1);
            state.Update("1");
            Assert.Equal("1", state.Value());
            backend.SetCurrentKey(2);
            Assert.Null(state.Value());
            backend.SetCurrentKey(1);
            state.Clear();
            Assert.Null(state.Value());
            state.Update("17");
            Assert.Equal("17", state.Value());
            state.Update(null);
            Assert.Null(state.Value());
            Assert.Equal(0, NumEntries(backend));
            snapshot = RunSnapshot(backend);
        }

        using (ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(
            IntSerializer.Instance, snapshot))
        {
            CheckKeys(backend, GetState(backend, descriptor), state => state.Value(), null, null);
        }
    }

    // ------------------------------------------------------------------------
    //  list state
    // ------------------------------------------------------------------------

    [Fact]
    public void TestListState()
    {
        var descriptor = new ListStateDescriptor<string>("id");
        IKeyedStateHandle snapshot1, snapshot2;
        using (ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance))
        {
            IListState<string> state = GetState(backend, descriptor);

            // some modifications to the state
            backend.SetCurrentKey(1);
            Assert.Null(state.Get());
            state.Add("1");
            backend.SetCurrentKey(2);
            Assert.Null(state.Get());
            state.Update(["2"]);

            // draw a snapshot
            snapshot1 = RunSnapshot(backend)!;

            // make some more modifications
            for (int key = 1; key <= 3; key++)
            {
                backend.SetCurrentKey(key);
                state.Add("u" + key);
            }

            // draw another snapshot
            snapshot2 = RunSnapshot(backend)!;

            // validate the original state
            Check(backend, ["1", "u1"], ["2", "u2"], ["u3"]);
        }

        // restore the first snapshot and validate it
        using (ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(
            IntSerializer.Instance, snapshot1))
        {
            snapshot1.DiscardState();
            Check(backend, ["1"], ["2"], null);
        }

        // restore the second snapshot and validate it
        using (ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(
            IntSerializer.Instance, snapshot2))
        {
            snapshot2.DiscardState();
            Check(backend, ["1", "u1"], ["2", "u2"], ["u3"]);
        }

        void Check(IKeyedStateBackend<int> backend, params string[]?[] expected) =>
            CheckKeys(backend, GetState(backend, descriptor), state => state.Get()?.ToArray(), expected);
    }

    /// <summary>This test verifies that all list states are consistent in not allowing null as list or
    /// element.</summary>
    [Fact]
    public void TestListStateNulls()
    {
        using ICheckpointableKeyedStateBackend<string> backend = CreateKeyedBackend(
            StringSerializer.Instance);
        IListState<string> state = GetState(backend, new ListStateDescriptor<string>("my-state"));
        backend.SetCurrentKey("abc");
        Assert.Null(state.Get());

        Assert.Throws<ArgumentNullException>(() => state.Add(null!));
        Assert.Throws<ArgumentNullException>(() => state.AddAll(["3", null!, "5"]));
        Assert.Throws<ArgumentNullException>(() => state.AddAll(null!));
        Assert.Throws<ArgumentNullException>(() => state.Update(["3", null!, "5"]));
        Assert.Throws<ArgumentNullException>(() => state.Update(null!));

        // Not in Java: a failed update changes nothing
        Assert.Null(state.Get());
        Assert.Equal(0, NumEntries(backend));
    }

    [Fact]
    public void TestListStateAPIs()
    {
        using ICheckpointableKeyedStateBackend<string> backend = CreateKeyedBackend(
            StringSerializer.Instance);
        IListState<long> state = GetState(backend, new ListStateDescriptor<long>("my-state"));

        backend.SetCurrentKey("def");
        Assert.Null(state.Get());
        state.Add(17);
        state.Add(11);
        Assert.Equal([17L, 11L], state.Get()!);

        // update(emptyList) should remain the value null
        state.Update([]);
        Assert.Null(state.Get());
        state.Update([10, 16]);
        Assert.Equal([10L, 16L], state.Get()!);

        backend.SetCurrentKey("abc");
        Assert.Null(state.Get());

        backend.SetCurrentKey("g");
        Assert.Null(state.Get());
        state.AddAll([]);
        Assert.Null(state.Get());
        state.AddAll([3, 4]);
        Assert.Equal([3L, 4L], state.Get()!);
        state.AddAll([]);
        Assert.Equal([3L, 4L], state.Get()!);
        state.AddAll([5, 6]);
        Assert.Equal([3L, 4L, 5L, 6L], state.Get()!);
        state.Update([1, 2]);
        Assert.Equal([1L, 2L], state.Get()!);

        backend.SetCurrentKey("def");
        Assert.Equal([10L, 16L], state.Get()!);
        state.Clear();
        Assert.Null(state.Get());

        backend.SetCurrentKey("g");
        state.Add(3);
        state.Add(2);
        state.Add(1);

        backend.SetCurrentKey("def");
        Assert.Null(state.Get());

        backend.SetCurrentKey("g");
        Assert.Equal([1L, 2L, 3L, 2L, 1L], state.Get()!);
        state.Update([5, 6]);
        Assert.Equal([5L, 6L], state.Get()!);
        state.Clear();

        // make sure all lists / maps are cleared
        Assert.Equal(0, NumEntries(backend));
    }

    /// <summary>Not in Java: the state does not keep the lists that it is given.</summary>
    [Fact]
    public void TestListStateCopiesList()
    {
        using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance);
        IListState<long> state = GetState(backend, new ListStateDescriptor<long>("my-state"));
        backend.SetCurrentKey(1);
        List<long> list = [1, 2];
        state.Update(list);
        list.Add(3);
        Assert.Equal([1L, 2L], state.Get()!);
        state.Clear();
        state.AddAll(list);
        list.Add(4);
        Assert.Equal([1L, 2L, 3L], state.Get()!);
    }

    [Fact]
    public void TestListStateMerging() =>
        CheckMerging<IInternalListState<string, int, long>, IEnumerable<long>>(
            backend => (IInternalListState<string, int, long>)backend.GetPartitionedState(
                0, IntSerializer.Instance, new ListStateDescriptor<long>("my-state")),
            result => Assert.Equal([11L, 22L, 33L, 44L, 55L], result.Order()));

    /// <summary>Merges the state of several namespaces, in which the numbers 11, 22, 33, 44 and 55 were
    /// added.</summary>
    private void CheckMerging<TState, TOut>(
        Func<ICheckpointableKeyedStateBackend<string>, TState> getState, Action<TOut> check)
        where TState : IMergingState<long, TOut>
    {
        using ICheckpointableKeyedStateBackend<string> backend = CreateKeyedBackend(
            StringSerializer.Instance);
        TState state = getState(backend);

        // populate the different namespaces
        //  - abc spreads the values over three namespaces
        //  - def spreads the values over two namespaces (one empty)
        //  - ghi is empty
        //  - jkl has all elements already in the target namespace
        //  - mno has all elements already in one source namespace
        Add("abc", 1, 33, 55);
        Add("abc", 2, 22, 11);
        Add("abc", 3, 44);
        Add("def", 1, 11, 44);
        Add("def", 3, 22, 55, 33);
        Add("jkl", 1, 11, 22, 33, 44, 55);
        Add("mno", 3, 11, 22, 33, 44, 55);

        foreach (string key in new[] { "abc", "def", "ghi", "jkl", "mno" })
        {
            backend.SetCurrentKey(key);
            ((dynamic)state).MergeNamespaces(1, new[] { 2, 3 });
            SetNamespace(1);
            if (key == "ghi")
            {
                Assert.Equal(default, state.Get());
            }
            else
            {
                check(state.Get()!);
            }
        }

        // make sure all lists / maps are cleared
        Assert.Equal(4, NumEntries(backend));
        foreach (string key in new[] { "abc", "def", "ghi", "jkl", "mno" })
        {
            backend.SetCurrentKey(key);
            SetNamespace(1);
            state.Clear();
        }

        Assert.Equal(0, NumEntries(backend));

        void SetNamespace(int ns) => ((dynamic)state).SetCurrentNamespace(ns);

        void Add(string key, int ns, params long[] values)
        {
            backend.SetCurrentKey(key);
            SetNamespace(ns);
            foreach (long value in values)
            {
                state.Add(value);
            }
        }
    }

    // ------------------------------------------------------------------------
    //  reducing and aggregating state
    // ------------------------------------------------------------------------

    [Fact]
    public void TestReducingState()
    {
        var descriptor = new ReducingStateDescriptor<string>("id", new AppendingReduce());
        IKeyedStateHandle snapshot1, snapshot2;
        using (ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance))
        {
            IReducingState<string> state = GetState(backend, descriptor);

            // some modifications to the state
            backend.SetCurrentKey(1);
            Assert.Null(state.Get());
            state.Add("1");
            backend.SetCurrentKey(2);
            Assert.Null(state.Get());
            state.Add("2");

            // draw a snapshot
            snapshot1 = RunSnapshot(backend)!;

            // make some more modifications
            for (int key = 1; key <= 3; key++)
            {
                backend.SetCurrentKey(key);
                state.Add("u" + key);
            }

            // draw another snapshot
            snapshot2 = RunSnapshot(backend)!;

            // validate the original state
            Check(backend, "1,u1", "2,u2", "u3");
        }

        // restore the first snapshot and validate it
        using (ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(
            IntSerializer.Instance, snapshot1))
        {
            snapshot1.DiscardState();
            Check(backend, "1", "2", null);
        }

        // restore the second snapshot and validate it
        using (ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(
            IntSerializer.Instance, snapshot2))
        {
            snapshot2.DiscardState();
            Check(backend, "1,u1", "2,u2", "u3");
        }

        void Check(IKeyedStateBackend<int> backend, params string?[] expected) =>
            CheckKeys(backend, GetState(backend, descriptor), state => state.Get(), expected);
    }

    private static ReducingStateDescriptor<long> SumDescriptor() => new("my-state", new SumReduce());

    private static AggregatingStateDescriptor<long, MutableLong, long> MutableSumDescriptor() =>
        new("my-state", new MutableAggregatingAddingFunction());

    private static AggregatingStateDescriptor<long, long, long> ImmutableSumDescriptor() =>
        new("my-state", new ImmutableAggregatingAddingFunction());

    [Fact]
    public void TestReducingStateAddAndGet() => CheckAddAndGet(backend => GetState(backend, SumDescriptor()));

    [Fact]
    public void TestAggregatingStateAddAndGetWithMutableAccumulator() =>
        CheckAddAndGet(backend => GetState(backend, MutableSumDescriptor()));

    [Fact]
    public void TestAggregatingStateAddAndGetWithImmutableAccumulator() =>
        CheckAddAndGet(backend => GetState(backend, ImmutableSumDescriptor()));

    private void CheckAddAndGet(Func<IKeyedStateBackend<string>, IMergingState<long, long>> getState)
    {
        using ICheckpointableKeyedStateBackend<string> backend = CreateKeyedBackend(
            StringSerializer.Instance);
        IMergingState<long, long> state = getState(backend);

        // PORT NOTE: missing values are 0 instead of null
        backend.SetCurrentKey("abc");
        Assert.Equal(0, state.Get());

        backend.SetCurrentKey("def");
        Assert.Equal(0, state.Get());
        state.Add(17);
        state.Add(11);
        Assert.Equal(28, state.Get());

        backend.SetCurrentKey("abc");
        Assert.Equal(0, state.Get());

        backend.SetCurrentKey("g");
        Assert.Equal(0, state.Get());
        state.Add(1);
        state.Add(2);

        backend.SetCurrentKey("def");
        Assert.Equal(28, state.Get());
        state.Clear();
        Assert.Equal(0, state.Get());

        backend.SetCurrentKey("g");
        state.Add(3);
        state.Add(2);
        state.Add(1);

        backend.SetCurrentKey("def");
        Assert.Equal(0, state.Get());

        backend.SetCurrentKey("g");
        Assert.Equal(9, state.Get());
        state.Clear();

        // make sure all lists / maps are cleared
        Assert.Equal(0, NumEntries(backend));
    }

    [Fact]
    public void TestReducingStateMerging() =>
        CheckMerging<IInternalReducingState<string, int, long>, long>(
            backend => (IInternalReducingState<string, int, long>)backend.GetPartitionedState(
                0, IntSerializer.Instance, SumDescriptor()),
            result => Assert.Equal(165, result));

    /// <summary>Not in Java: without namespaces to merge, nothing happens. A null value removes the state,
    /// and a namespace is required.</summary>
    [Fact]
    public void TestMergingStateWithNulls()
    {
        using ICheckpointableKeyedStateBackend<string> backend = CreateKeyedBackend(
            StringSerializer.Instance);
        backend.SetCurrentKey("key");
        void Check<TState>(StateDescriptor<TState, string> descriptor)
            where TState : IMergingState<string, string>
        {
            TState state = backend.GetPartitionedState("a", StringSerializer.Instance, descriptor);
            var mergingState = (IInternalMergingState<string, string, string, string, string>)(object)state;
            state.Add("1");
            mergingState.MergeNamespaces("a", null);
            mergingState.MergeNamespaces("a", []);
            mergingState.MergeNamespaces("a", ["b", "c"]);
            Assert.Equal("1", state.Get());

            state.Add("2");
            Assert.Equal("12", state.Get());
            state.Add(null!);
            Assert.Null(state.Get());
            Assert.Equal(0, NumEntries(backend));

            Assert.Throws<ArgumentNullException>(() => mergingState.SetCurrentNamespace(null!));
            state.Add("3");
            Assert.Equal("3", state.Get());
            state.Clear();
        }

        Check(new ReducingStateDescriptor<string>("reducing", (a, b) => a + b, StringSerializer.Instance));
        Check(new AggregatingStateDescriptor<string, string, string>(
            "aggregating", new Concatenate(), StringSerializer.Instance));
    }

    private sealed class Concatenate : IAggregateFunction<string, string, string>
    {
        public string CreateAccumulator() => "";

        public string Add(string value, string accumulator) => accumulator + value;

        public string GetResult(string accumulator) => accumulator;

        public string Merge(string a, string b) => a + b;
    }

    [Fact]
    public void TestAggregatingStateMergingWithMutableAccumulator() =>
        CheckMerging<IInternalAggregatingState<string, int, long, MutableLong, long>, long>(
            backend => (IInternalAggregatingState<string, int, long, MutableLong, long>)backend
                .GetPartitionedState(0, IntSerializer.Instance, MutableSumDescriptor()),
            result => Assert.Equal(165, result));

    [Fact]
    public void TestAggregatingStateMergingWithImmutableAccumulator() =>
        CheckMerging<IInternalAggregatingState<string, int, long, long, long>, long>(
            backend => (IInternalAggregatingState<string, int, long, long, long>)backend.GetPartitionedState(
                0, IntSerializer.Instance, ImmutableSumDescriptor()),
            result => Assert.Equal(165, result));

    /// <summary>Not in Java: in Java, an aggregate function that fails for the first value leaves state
    /// behind that makes the next snapshot fail.</summary>
    [Fact]
    public void TestSnapshotAfterFailingAggregateFunction()
    {
        var descriptor = new AggregatingStateDescriptor<string, string, string>(
            "id", new FailingAggregateFunction());
        IKeyedStateHandle snapshot;
        using (ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance))
        {
            IAggregatingState<string, string> state = GetState(backend, descriptor);
            backend.SetCurrentKey(1);
            AddFailingValue();
            Assert.Null(state.Get());
            Assert.Equal(0, NumEntries(backend));
            backend.SetCurrentKey(2);
            state.Add("a");
            AddFailingValue();
            state.Add("b");
            snapshot = RunSnapshot(backend)!;

            void AddFailingValue() => Assert.Throws<FormatException>(() => state.Add("fail"));
        }

        using (ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(
            IntSerializer.Instance, snapshot))
        {
            CheckKeys(backend, GetState(backend, descriptor), state => state.Get(), null, "ab");
        }
    }

    // ------------------------------------------------------------------------
    //  map state
    // ------------------------------------------------------------------------

    [Fact]
    public void TestMapState()
    {
        var descriptor = new MapStateDescriptor<int, string>("id");
        IKeyedStateHandle snapshot1, snapshot2;
        using (ICheckpointableKeyedStateBackend<string> backend = CreateKeyedBackend(
            StringSerializer.Instance))
        {
            IMapState<int, string> state = GetState(backend, descriptor);

            // some modifications to the state
            backend.SetCurrentKey("1");
            Assert.Null(state.Get(1));
            state.Put(1, "1");
            backend.SetCurrentKey("2");
            Assert.Null(state.Get(2));
            state.Put(2, "2");

            // put entry with different userKeyOffset
            backend.SetCurrentKey("11");
            state.Put(11, "11");

            backend.SetCurrentKey("1");
            Assert.True(state.Contains(1));
            Assert.Equal("1", state.Get(1));

            // draw a snapshot
            snapshot1 = RunSnapshot(backend)!;

            // make some more modifications
            backend.SetCurrentKey("1");
            state.Put(1, "101");
            backend.SetCurrentKey("2");
            state.Put(102, "102");
            backend.SetCurrentKey("3");
            state.Put(103, "103");
            state.PutAll(new Dictionary<int, string> { [1031] = "1031", [1032] = "1032" });

            // draw another snapshot
            snapshot2 = RunSnapshot(backend)!;

            // validate the original state
            CheckSecond(backend);
            Assert.True(state.Contains(103));
            Assert.Equal([103, 1031, 1032], state.Keys().Order());
            Assert.Equal(["103", "1031", "1032"], state.Values().Order(StringComparer.Ordinal));

            // make some more modifications
            backend.SetCurrentKey("1");
            state.Clear();
            Assert.False(state.Contains(1));
            backend.SetCurrentKey("2");
            state.Remove(102);
            Assert.False(state.Contains(102));
            backend.SetCurrentKey("3");

            // PORT NOTE: Java changes the state with the iterator
            foreach ((int key, string value) in state.Entries())
            {
                if (value.Length != 4)
                {
                    state.Remove(key);
                }
                else
                {
                    state.Put(key, value + "_updated");
                }
            }

            Assert.Equal(
                ["1031_updated", "1032_updated"],
                state.Entries().Select(entry => entry.Value).Order(StringComparer.Ordinal));
        }

        // restore the first snapshot and validate it
        using (ICheckpointableKeyedStateBackend<string> backend =
            CreateKeyedBackend(StringSerializer.Instance, snapshot1))
        {
            snapshot1.DiscardState();
            Check(backend, "1", new() { [1] = "1" });
            Check(backend, "2", new() { [2] = "2" });
            Check(backend, "3", []);
            Check(backend, "11", new() { [11] = "11" });
        }

        // restore the second snapshot and validate it
        using (ICheckpointableKeyedStateBackend<string> backend =
            CreateKeyedBackend(StringSerializer.Instance, snapshot2))
        {
            snapshot2.DiscardState();
            CheckSecond(backend);
        }

        void CheckSecond(IKeyedStateBackend<string> backend)
        {
            Check(backend, "11", new() { [11] = "11" });
            Check(backend, "1", new() { [1] = "101" });
            Check(backend, "2", new() { [2] = "2", [102] = "102" });
            Check(backend, "3", new() { [103] = "103", [1031] = "1031", [1032] = "1032" });
        }

        void Check(IKeyedStateBackend<string> backend, string key, Dictionary<int, string> expected)
        {
            IMapState<int, string> state = GetState(backend, descriptor);
            backend.SetCurrentKey(key);
            Assert.Equal(expected, state.Entries().ToDictionary(entry => entry.Key, entry => entry.Value));
            Assert.All(expected, entry => Assert.Equal(entry.Value, state.Get(entry.Key)));
        }
    }

    [Fact]
    public void TestMapStateIsEmpty()
    {
        using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance);
        IMapState<int, long> state = GetState(backend, new MapStateDescriptor<int, long>("id"));
        backend.SetCurrentKey(1);
        Assert.True(state.IsEmpty());

        const int StateSize = 1024;
        for (int i = 0; i < StateSize; i++)
        {
            state.Put(i, i * 2L);
            Assert.False(state.IsEmpty());
        }

        for (int i = 0; i < StateSize; i++)
        {
            Assert.False(state.IsEmpty());
            state.Remove(i);
        }

        Assert.True(state.IsEmpty());

        // Not in Java
        Assert.Equal(0, NumEntries(backend));
    }

    /// <summary>Verify that entries can be changed and removed while the map is enumerated. PORT NOTE: Java
    /// does this with the iterator of the map.</summary>
    [Fact]
    public void TestMapStateIteratorArbitraryAccess()
    {
        using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance);
        IMapState<int, long> state = GetState(backend, new MapStateDescriptor<int, long>("id"));
        backend.SetCurrentKey(1);

        const int StateSize = 4096;
        for (int i = 0; i < StateSize; i++)
        {
            state.Put(i, i * 2L);
        }

        var random = new Random(1);
        var expected = new Dictionary<int, long>();
        var visited = new List<int>();
        foreach ((int key, long value) in state.Entries())
        {
            Assert.Equal(key * 2L, value);
            switch (random.Next(3))
            {
                case 0:
                    state.Remove(key);
                    break;
                case 1:
                    state.Put(key, -key);
                    expected.Add(key, -key);
                    break;
                default:
                    expected.Add(key, value);
                    break;
            }

            visited.Add(key);
        }

        Assert.Equal(Enumerable.Range(0, StateSize), visited.Order());
        Assert.Equal(expected, state.Entries().ToDictionary(entry => entry.Key, entry => entry.Value));
    }

    [Fact]
    public void TestMapStateGetKeys()
    {
        const int Count = 1000;
        const string StateName = "get-keys-test";
        using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance);
        var descriptor = new MapStateDescriptor<string, int>(StateName);

        for (int key = 0; key < 2 * Count; key++)
        {
            IMapState<string, int> state = backend.GetPartitionedState(
                key < Count ? "ns1" : "ns2", StringSerializer.Instance, descriptor);
            backend.SetCurrentKey(key);
            state.Put("he", key * 2);
            state.Put("ho", key * 2);
        }

        Assert.Equal(Enumerable.Range(0, Count), backend.GetKeys(StateName, "ns1").Order());
        Assert.Equal(Enumerable.Range(Count, Count), backend.GetKeys(StateName, "ns2").Order());
    }

    [Fact]
    public void TestMapStateGetKeysAndNamespaces()
    {
        const int Count = 1000;
        const string StateName = "get-keys-test";
        string[] namespaces = ["ns1", "ns2"];
        using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance);
        var state = (IInternalMapState<int, string, string, int>)backend.CreateOrUpdateInternalState(
            StringSerializer.Instance,
            new MapStateDescriptor<string, int>(
                StateName, StringSerializer.Instance, IntSerializer.Instance));
        for (int key = 0; key < Count; key++)
        {
            backend.SetCurrentKey(key);
            foreach (string ns in namespaces)
            {
                state.SetCurrentNamespace(ns);
                state.Put("hello", key);
                state.Put("world", key);
            }
        }

        Assert.Equal(
            from ns in namespaces from key in Enumerable.Range(0, Count) select (key, ns),
            backend.GetKeysAndNamespaces<string>(StateName).OrderBy(e => e.Namespace, StringComparer.Ordinal)
                .ThenBy(e => e.Key));
    }

    /// <summary>A map can hold null, also if its serializer does not support it. In Java, a savepoint then
    /// fails.</summary>
    [Fact]
    public void TestMapStateWithNullValue()
    {
        var descriptor =
            new MapStateDescriptor<int, string>("id", IntSerializer.Instance, new NullUnsafeTypeSerializer());
        IKeyedStateHandle snapshot;
        using (ICheckpointableKeyedStateBackend<string> backend = CreateKeyedBackend(
            new NullUnsafeTypeSerializer()))
        {
            IMapState<int, string> state = GetState(backend, descriptor);
            backend.SetCurrentKey("key");

            // this should not throw an exception
            state.Put(1, null!);
            state.Put(2, "2");
            Assert.True(state.Contains(1));
            Assert.Null(state.Get(1));
            snapshot = RunSnapshot(backend)!;
        }

        // Not in Java
        using (ICheckpointableKeyedStateBackend<string> backend =
            CreateKeyedBackend(new NullUnsafeTypeSerializer(), snapshot))
        {
            IMapState<int, string> state = GetState(backend, descriptor);
            backend.SetCurrentKey("key");
            Assert.True(state.Contains(1));
            Assert.Null(state.Get(1));
            Assert.Equal("2", state.Get(2));
        }
    }

    // ------------------------------------------------------------------------
    //  empty state
    // ------------------------------------------------------------------------

    /// <summary>Verify that empty state yields null, or no entries. PORT NOTE: these are several tests in
    /// Java, which also has default values for state.</summary>
    [Fact]
    public void TestStateDefaultValue()
    {
        using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance);
        backend.SetCurrentKey(1);

        IValueState<string> value = GetState(backend, new ValueStateDescriptor<string>("value"));
        Assert.Null(value.Value());
        value.Update("Ciao");
        Assert.Equal("Ciao", value.Value());
        value.Clear();
        Assert.Null(value.Value());

        IReducingState<string> reducing =
            GetState(backend, new ReducingStateDescriptor<string>("reducing", new AppendingReduce()));
        Assert.Null(reducing.Get());
        reducing.Add("Ciao");
        Assert.Equal("Ciao", reducing.Get());
        reducing.Clear();
        Assert.Null(reducing.Get());

        IListState<string> list = GetState(backend, new ListStateDescriptor<string>("list"));
        Assert.Null(list.Get());
        list.Update(["Ciao", "Bello"]);
        Assert.Equal(["Ciao", "Bello"], list.Get()!);
        list.Clear();
        Assert.Null(list.Get());

        IMapState<string, string> map = GetState(backend, new MapStateDescriptor<string, string>("map"));
        Assert.Empty(map.Entries());
        Assert.Empty(map.Keys());
        Assert.Empty(map.Values());
        map.Put("Ciao", "Hello");
        map.Put("Bello", "Nice");
        Assert.Equal("Hello", map.Get("Ciao"));
        Assert.Equal("Nice", map.Get("Bello"));
        map.Clear();
        Assert.Empty(map.Entries());
        Assert.Null(map.Get("Ciao"));
        map.Remove("Ciao");
        Assert.Equal(0, NumEntries(backend));
    }

    [Fact]
    public void TestSnapshotNonAccessedState()
    {
        var descriptor = new MapStateDescriptor<int, string>("test-name");
        IKeyedStateHandle? snapshot;
        using (ICheckpointableKeyedStateBackend<string> backend = CreateKeyedBackend(
            StringSerializer.Instance))
        {
            // write some state to be snapshotted
            IMapState<int, string> state = GetState(backend, descriptor);
            backend.SetCurrentKey("1");
            state.Put(11, "foo");
            backend.SetCurrentKey("2");
            state.Put(8, "bar");
            backend.SetCurrentKey("3");
            state.Put(91, "hello world");
            snapshot = RunSnapshot(backend);
        }

        // now take a snapshot again without accessing the state
        using (ICheckpointableKeyedStateBackend<string> backend =
            CreateKeyedBackend(StringSerializer.Instance, snapshot))
        {
            snapshot = RunSnapshot(backend);
        }

        // we restore again and try to access previous state
        using (ICheckpointableKeyedStateBackend<string> backend =
            CreateKeyedBackend(StringSerializer.Instance, snapshot))
        {
            IMapState<int, string> state = GetState(backend, descriptor);
            backend.SetCurrentKey("1");
            Assert.Equal("foo", state.Get(11));
            backend.SetCurrentKey("2");
            Assert.Equal("bar", state.Get(8));
            backend.SetCurrentKey("3");
            Assert.Equal("hello world", state.Get(91));
            snapshot!.DiscardState();
        }
    }

    [Fact]
    public void TestEmptyStateCheckpointing()
    {
        using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance);
        IKeyedStateHandle? snapshot = RunSnapshot(backend);
        Assert.Null(snapshot);
        CreateKeyedBackend(IntSerializer.Instance, snapshot).Dispose();
    }

    [Fact]
    public void TestNumStateEntries()
    {
        using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance);
        Assert.Equal(0, NumEntries(backend));

        IValueState<string> state = GetState(backend, new ValueStateDescriptor<string>("id"));
        backend.SetCurrentKey(0);
        state.Update("hello");
        state.Update("ciao");
        Assert.Equal(1, NumEntries(backend));

        backend.SetCurrentKey(42);
        state.Update("foo");
        Assert.Equal(2, NumEntries(backend));

        backend.SetCurrentKey(0);
        state.Clear();
        Assert.Equal(1, NumEntries(backend));

        backend.SetCurrentKey(42);
        state.Clear();
        Assert.Equal(0, NumEntries(backend));
    }

    // ------------------------------------------------------------------------
    //  another parallelism
    // ------------------------------------------------------------------------

    /// <summary>
    /// This test verifies that state is correctly assigned to key groups and that restore restores the
    /// relevant key groups in the backend.
    ///
    /// <para>We have 128 key groups. Initially, some backends with different states are responsible for all
    /// the key groups. Different backends for the same operator may contain different states if we create the
    /// state in runtime. Then we snapshot, split up the state and restore into another number of backends.
    /// Then we make sure that the state is only available in the correct backend.</para>
    /// </summary>
    [Theory]
    [InlineData(4, 2)] // scale down
    [InlineData(2, 4)] // scale up
    [InlineData(2, 2)] // no rescale
    [InlineData(15, 77)] // scale up, distributed unevenly
    [InlineData(77, 15)] // scale down, distributed unevenly
    public void TestKeyGroupSnapshotRestore(int sourceParallelism, int targetParallelism)
    {
        const int MaxParallelism = 128;
        var random = new Random(1);
        int NewKeyInKeyGroup(int keyGroup)
        {
            while (true)
            {
                int key = random.Next(int.MinValue, int.MaxValue);
                if (KeyGroupRangeAssignment.AssignToKeyGroup(key, MaxParallelism) == keyGroup)
                {
                    return key;
                }
            }
        }

        // all states have different name to mock that all the parallelisms of one operator have different
        // states.
        static ValueStateDescriptor<string> NewDescriptor(int keyGroup) => new("state" + keyGroup);

        int[] keys = [.. Enumerable.Range(0, MaxParallelism).Select(NewKeyInKeyGroup)];
        var snapshots = new List<IKeyedStateHandle>();
        for (int i = 0; i < sourceParallelism; i++)
        {
            KeyGroupRange range =
                KeyGroupRangeAssignment.ComputeKeyGroupRangeForOperatorIndex(
                    MaxParallelism, sourceParallelism, i);
            using ICheckpointableKeyedStateBackend<int> backend =
                CreateKeyedBackend(IntSerializer.Instance, MaxParallelism, range);
            foreach (int keyGroup in range)
            {
                backend.SetCurrentKey(keys[keyGroup]);
                GetState(backend, NewDescriptor(keyGroup)).Update("value" + keyGroup);
            }

            snapshots.Add(RunSnapshot(backend)!);
        }

        // redistribute the state, restore and verify
        for (int i = 0; i < targetParallelism; i++)
        {
            KeyGroupRange range =
                KeyGroupRangeAssignment.ComputeKeyGroupRangeForOperatorIndex(
                    MaxParallelism, targetParallelism, i);
            using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(
                IntSerializer.Instance,
                MaxParallelism,
                range,
                [.. snapshots.Select(snapshot => snapshot.GetIntersection(range))]);
            Assert.Equal(range.NumberOfKeyGroups, NumEntries(backend));
            foreach (int keyGroup in range)
            {
                backend.SetCurrentKey(keys[keyGroup]);
                Assert.Equal("value" + keyGroup, GetState(backend, NewDescriptor(keyGroup)).Value());
            }
        }
    }

    /// <summary>Not in Java: with more than 128 key groups, the key groups need two bytes in a savepoint.
    /// All entries of all key groups are found again, by an instance that restores two halves, and by two
    /// instances that restore a half each.</summary>
    [Fact]
    public void TestManyKeyGroups()
    {
        const int NumberOfKeyGroups = 1000;
        const int NumberOfKeys = 3000;
        var descriptor = new MapStateDescriptor<string, int>("map");
        KeyGroupRange[] halves = [new(0, 499), new(500, 999)];
        static int KeyGroup(int key) => KeyGroupRangeAssignment.AssignToKeyGroup(key, NumberOfKeyGroups);

        ICheckpointableKeyedStateBackend<int> NewBackend(
            KeyGroupRange range, params IKeyedStateHandle?[] state) =>
            CreateKeyedBackend(IntSerializer.Instance, NumberOfKeyGroups, range, state);

        void Check(ICheckpointableKeyedStateBackend<int> backend)
        {
            IMapState<string, int> state = GetState(backend, descriptor);
            int count = 0;
            for (int key = 0; key < NumberOfKeys; key++)
            {
                if (backend.KeyGroupRange.Contains(KeyGroup(key)))
                {
                    backend.SetCurrentKey(key);
                    Assert.Equal(KeyGroup(key), CurrentKeyGroup(backend));
                    Assert.Equal([new("a", key), new("b", -key)], state.Entries().OrderBy(e => e.Key));
                    count++;
                }
            }

            Assert.Equal(count, NumEntries(backend));
        }

        IKeyedStateHandle? Fill(KeyGroupRange range)
        {
            using ICheckpointableKeyedStateBackend<int> backend = NewBackend(range);
            IMapState<string, int> state = GetState(backend, descriptor);
            foreach (int key in Enumerable.Range(0, NumberOfKeys).Where(key => range.Contains(KeyGroup(key))))
            {
                backend.SetCurrentKey(key);
                state.PutAll(new Dictionary<string, int> { ["a"] = key, ["b"] = -key });
            }

            return RunSnapshot(backend);
        }

        IKeyedStateHandle[] snapshots = [.. halves.Select(half => Fill(half)!)];
        IKeyedStateHandle all;
        using (ICheckpointableKeyedStateBackend<int> backend = NewBackend(new(0, 999), snapshots))
        {
            Check(backend);
            all = RunSnapshot(backend)!;
        }

        foreach (KeyGroupRange half in halves)
        {
            using ICheckpointableKeyedStateBackend<int> backend = NewBackend(half, all.GetIntersection(half));
            Check(backend);
        }
    }

    /// <summary>Not in Java: a snapshot can have more key groups than the instance that restores it. A
    /// savepoint has to be cut to the right ones first.</summary>
    [Fact]
    public void TestRestoreWithOtherKeyGroups()
    {
        var descriptor = new ValueStateDescriptor<int>("id");
        IKeyedStateHandle snapshot;
        using (ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance))
        {
            foreach (int key in Enumerable.Range(0, 100))
            {
                backend.SetCurrentKey(key);
                GetState(backend, descriptor).Update(key);
            }

            snapshot = RunSnapshot(backend)!;
        }

        ICheckpointableKeyedStateBackend<int> Restore(KeyGroupRange range) =>
            CreateKeyedBackend(IntSerializer.Instance, 10, range, snapshot);

        if (UseSavepoints)
        {
            var exception = Assert.Throws<BackendBuildingException>(() => Restore(new(3, 5)));
            Assert.Equal("The key group must belong to the backend", exception.InnerException!.Message);
            return;
        }

        using ICheckpointableKeyedStateBackend<int> restored = Restore(new(3, 5));
        IValueState<int> state = GetState(restored, descriptor);
        IEnumerable<int> keys = Enumerable.Range(0, 100)
            .Where(key => KeyGroupRangeAssignment.AssignToKeyGroup(key, 10) is >= 3 and <= 5);
        Assert.Equal(keys, restored.GetKeys("id", Void).Order());
        Assert.All(keys, key =>
        {
            restored.SetCurrentKey(key);
            Assert.Equal(key, state.Value());
        });
    }

    // ------------------------------------------------------------------------
    //  closing resources
    // ------------------------------------------------------------------------

    /// <summary>Not in Java: a restore closes what it opens, and can be stopped at any time by closing the
    /// registry.</summary>
    [Fact]
    public void TestStreamsOfRestoreAreClosed()
    {
        var descriptor = new ValueStateDescriptor<int>("id");
        IKeyedStateHandle NewSnapshot(int key)
        {
            using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance);
            backend.SetCurrentKey(key);
            GetState(backend, descriptor).Update(key);
            return RunSnapshot(backend)!;
        }

        var registry = new CloseableRegistry();
        int reads = 0;
        int stopAfter = int.MaxValue;
        var streams = new List<ObservedInputStream>();

        // the wrapped stream is read while it is registered, and one at a time
        void OnRead()
        {
            Assert.Equal(1, registry.NumberOfRegisteredCloseables);
            Assert.All(streams.SkipLast(1), stream => Assert.Equal(1, stream.Closed));
            if (++reads == stopAfter)
            {
                registry.Dispose();
            }
        }

        IKeyedStateHandle[] snapshots =
        [
            .. new[] { NewSnapshot(1), NewSnapshot(2) }.Cast<KeyGroupsStateHandle>().Select(handle =>
            {
                var observed = new ObservedStateHandle(handle.DelegateStateHandle, OnRead, streams.Add);
                return handle is KeyGroupsSavepointStateHandle
                    ? new KeyGroupsSavepointStateHandle(handle.GroupRangeOffsets, observed)
                    : new KeyGroupsStateHandle(handle.GroupRangeOffsets, observed);
            }),
        ];
        ICheckpointableKeyedStateBackend<int> Restore() => CreateKeyedBackend(
            IntSerializer.Instance, 10, new KeyGroupRange(0, 9), registry, snapshots);

        using (ICheckpointableKeyedStateBackend<int> backend = Restore())
        {
            Assert.Equal(2, NumEntries(backend));
            Assert.Equal(0, registry.NumberOfRegisteredCloseables);
            Assert.False(registry.IsClosed);
        }

        Assert.Equal(2, streams.Count);
        Assert.All(streams, stream => Assert.Equal(1, stream.Closed));

        // stop at each point
        int allReads = reads;
        Assert.InRange(allReads, 4, 1000);
        for (stopAfter = 1; stopAfter < allReads; stopAfter++)
        {
            reads = 0;
            registry = new CloseableRegistry();
            streams.Clear();
            var exception = Assert.Throws<BackendBuildingException>(() => Restore());
            Assert.IsType<IOException>(exception.InnerException);
            Assert.Equal(stopAfter, reads);
            Assert.All(streams, stream => Assert.Equal(1, stream.Closed));
        }
    }

    /// <summary>Not in Java, where this is only checked for snapshots of other state backends: a backend that
    /// is disposed of without closing it stops its snapshots as well.</summary>
    [Fact]
    public void TestDisposeStopsSnapshots()
    {
        if (UseSavepoints)
        {
            return; // these don't belong to the backend
        }

        using var reached = new ManualResetEventSlim();
        using var continueWriting = new ManualResetEventSlim();
        var streamFactory = new BlockingStreamFactory(10) { Reached = reached, Continue = continueWriting };
        ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance);
        backend.SetCurrentKey(1);
        GetState(backend, new ValueStateDescriptor<int>("id")).Update(1);
        IRunnableFuture<SnapshotResult<IKeyedStateHandle>> running = StartSnapshot(backend, streamFactory);
        IRunnableFuture<SnapshotResult<IKeyedStateHandle>> notStarted = StartSnapshot(backend, streamFactory);
        TestThread runner = TestThread.Start(running.Run);
        reached.Wait();

        backend.Dispose();
        Assert.True(Assert.Single(streamFactory.CreatedStreams).IsClosed);
        runner.Sync();
        Assert.True(running.Task.IsCanceled);
        Assert.True(notStarted.Task.IsCanceled);
        notStarted.Run();
        Assert.Single(streamFactory.CreatedStreams);

        // no more snapshots
        Assert.Throws<IOException>(() => StartSnapshot(backend, streamFactory));
        backend.Dispose();
    }

    // ------------------------------------------------------------------------
    //  wrong serializers
    // ------------------------------------------------------------------------

    [Fact]
    public void TestRestoreWithWrongKeySerializer()
    {
        // use an IntSerializer at first
        IKeyedStateHandle snapshot = TakeSnapshotWith(backend =>
            GetState(backend, new ValueStateDescriptor<string>("id")).Update("1"));

        // restore with the wrong key serializer
        var exception = Assert.ThrowsAny<Exception>(
            () => CreateKeyedBackend(DoubleSerializer.Instance, snapshot));
        Assert.IsType<StateMigrationException>(
            exception as StateMigrationException ?? exception.InnerException);
    }

    private IKeyedStateHandle TakeSnapshotWith(Action<IKeyedStateBackend<int>> update)
    {
        using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance);
        backend.SetCurrentKey(1);
        update(backend);
        return RunSnapshot(backend)!;
    }

    [Fact]
    public void TestValueStateRestoreWithWrongSerializers() =>
        CheckRestoreWithWrongSerializers(
            backend => GetState(backend, new ValueStateDescriptor<string>("id")).Update("1"),
            backend => GetState(backend, new ValueStateDescriptor<float>("id")));

    [Fact]
    public void TestListStateRestoreWithWrongSerializers() =>
        CheckRestoreWithWrongSerializers(
            backend => GetState(backend, new ListStateDescriptor<string>("id")).Add("1"),
            backend => GetState(backend, new ListStateDescriptor<float>("id")));

    [Fact]
    public void TestReducingStateRestoreWithWrongSerializers() =>
        CheckRestoreWithWrongSerializers(
            backend => GetState(
                backend, new ReducingStateDescriptor<string>("id", new AppendingReduce())).Add("1"),
            backend => GetState(backend, new ReducingStateDescriptor<long>("id", new SumReduce())));

    [Fact]
    public void TestMapStateRestoreWithWrongSerializers() =>
        CheckRestoreWithWrongSerializers(
            backend => GetState(backend, new MapStateDescriptor<string, string>("id")).Put("1", "first"),
            backend => GetState(backend, new MapStateDescriptor<string, float>("id")));

    private void CheckRestoreWithWrongSerializers(
        Action<IKeyedStateBackend<int>> update, Action<IKeyedStateBackend<int>> getState)
    {
        IKeyedStateHandle snapshot = TakeSnapshotWith(update);
        using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(
            IntSerializer.Instance, snapshot);
        Assert.Throws<StateMigrationException>(() => getState(backend));
    }

    // ------------------------------------------------------------------------

    /// <summary>Previously, it was possible to create partitioned state with <c>null</c> namespace. This test
    /// makes sure that this is prohibited now.</summary>
    [Fact]
    public void TestRequireNonNullNamespace()
    {
        using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance);
        var descriptor = new ValueStateDescriptor<string>("id");
        Assert.Throws<ArgumentNullException>(
            () => backend.GetPartitionedState(null!, VoidSerializer, descriptor));
        Assert.Throws<ArgumentNullException>(
            () => backend.GetPartitionedState<VoidNamespace, IValueState<string>, string>(
                Void, null!, descriptor));
        Assert.Throws<ArgumentNullException>(
            () => backend.GetPartitionedState<VoidNamespace, IValueState<string>, string>(
                null!, null!, descriptor));
    }

    /// <summary>Not in Java: a name can't be used for two kinds of state.</summary>
    [Fact]
    public void TestSameNameForOtherState()
    {
        using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance);
        GetState(backend, new ValueStateDescriptor<string>("id"));
        var exception = Assert.Throws<InvalidOperationException>(
            () => GetState(backend, new ListStateDescriptor<string>("id")));
        Assert.Contains("The state 'id' has already been registered", exception.Message);
        Assert.Throws<InvalidOperationException>(
            () => GetState(backend, new ValueStateDescriptor<int>("id")));

        // the first state still works
        backend.SetCurrentKey(1);
        IValueState<string> state = GetState(backend, new ValueStateDescriptor<string>("id"));
        state.Update("1");
        Assert.Equal("1", state.Value());
    }

    /// <summary>Not in Java: neither can a name be used for another kind of state after a restore, even if
    /// the values have the same type.</summary>
    [Fact]
    public void TestSameNameForOtherStateAfterRestore()
    {
        IKeyedStateHandle snapshot;
        using (ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance))
        {
            backend.SetCurrentKey(1);
            GetState(backend, new ValueStateDescriptor<long>("id")).Update(5);
            snapshot = RunSnapshot(backend)!;
        }

        void Check<TState, TValue>(StateDescriptor<TState, TValue> descriptor)
            where TState : IState
        {
            using ICheckpointableKeyedStateBackend<int> backend =
                CreateKeyedBackend(IntSerializer.Instance, snapshot);
            var exception = Assert.Throws<InvalidOperationException>(() => GetState(backend, descriptor));
            Assert.Equal(
                "Incompatible key/value state types. Was [Value], registered with "
                    + $"[{descriptor.Type}].",
                exception.Message);
        }

        Check(new ReducingStateDescriptor<long>("id", (a, b) => a + b, LongSerializer.Instance));
        Check(new ListStateDescriptor<long>("id"));
        Check(new MapStateDescriptor<long, long>("id"));
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestInvalidKeyGroups()
    {
        var exception = Assert.Throws<ArgumentException>(
            () => CreateKeyedBackend(IntSerializer.Instance, 0, KeyGroupRange.EmptyKeyGroupRange));
        Assert.Equal("NumberOfKeyGroups must be a positive number", exception.Message);
        exception = Assert.Throws<ArgumentException>(
            () => CreateKeyedBackend(IntSerializer.Instance, 2, new KeyGroupRange(0, 2)));
        Assert.StartsWith(
            "The total number of key groups must be at least the number in the key group range",
            exception.Message);
        CreateKeyedBackend(IntSerializer.Instance, 1, new KeyGroupRange(0, 0)).Dispose();
    }

    /// <summary>Not in Java: a key group that is already known is used as it is.</summary>
    [Fact]
    public void TestSetCurrentKeyAndKeyGroup()
    {
        using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance);
        IValueState<string> state = GetState(backend, new ValueStateDescriptor<string>("id"));
        int keyGroup = KeyGroupRangeAssignment.AssignToKeyGroup(7, 10);
        backend.SetCurrentKeyAndKeyGroup(7, keyGroup);
        Assert.Equal(7, backend.CurrentKey);
        Assert.Equal(keyGroup, CurrentKeyGroup(backend));
        state.Update("7");

        backend.SetCurrentKeyAndKeyGroup(7, (keyGroup + 1) % 10);
        Assert.Null(state.Value());
        backend.SetCurrentKey(7);
        Assert.Equal("7", state.Value());
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestKeySelectionListener()
    {
        using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance);
        var listener = new RecordingKeySelectionListener();
        backend.RegisterKeySelectionListener(listener);
        backend.SetCurrentKey(1);
        backend.SetCurrentKeyAndKeyGroup(2, KeyGroupRangeAssignment.AssignToKeyGroup(2, 10));
        Assert.Equal(2, backend.CurrentKey);
        Assert.True(backend.DeregisterKeySelectionListener(listener));
        Assert.False(backend.DeregisterKeySelectionListener(listener));
        backend.SetCurrentKey(3);
        Assert.Equal([1, 2], listener.Keys);
    }

    // ------------------------------------------------------------------------
    //  snapshots in the background
    // ------------------------------------------------------------------------

    /// <summary>The purpose of this test is to check that parallel snapshots are possible, and work even if a
    /// previous snapshot is still running and blocking.</summary>
    [Fact]
    public void TestParallelAsyncSnapshots()
    {
        using var reached = new ManualResetEventSlim();
        using var continueWriting = new ManualResetEventSlim();
        var streamFactory = new BlockingStreamFactory(10) { Reached = reached, Continue = continueWriting };

        using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance);

        // insert some data to the backend.
        IValueState<int> state = GetState(backend, new ValueStateDescriptor<int>("test"));
        SetValues(backend, state, 0, 10, i => i);

        IRunnableFuture<SnapshotResult<IKeyedStateHandle>> snapshot1 = StartSnapshot(backend, streamFactory);
        TestThread runner1 = TestThread.Start(snapshot1.Run);

        // after this call returns, we have a running snapshot-1 that is blocked in IO.
        reached.Wait();

        // do some updates in between the snapshots.
        SetValues(backend, state, 5, 15, i => i + 1);

        // we don't want to block the second snapshot.
        streamFactory.Reached = null;
        streamFactory.Continue = null;
        IRunnableFuture<SnapshotResult<IKeyedStateHandle>> snapshot2 = StartSnapshot(backend, streamFactory);

        // snapshot-2 should run and succeed, while snapshot-1 is still running and blocked in IO.
        TestThread.Start(snapshot2.Run).Sync();
        Assert.True(snapshot2.Task.IsCompletedSuccessfully);
        Assert.False(snapshot1.Task.IsCompleted);

        // we release the blocking IO so that snapshot-1 can also finish and succeed.
        continueWriting.Set();
        runner1.Sync();
        Assert.True(snapshot1.Task.IsCompletedSuccessfully);

        // Not in Java: each snapshot has the state of its time
        CheckValues(snapshot1, Enumerable.Range(0, 10));
        CheckValues(snapshot2, [0, 1, 2, 3, 4, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]);
    }

    /// <summary>Sets the state of the keys from start to end (exclusive).</summary>
    private static void SetValues(
        IKeyedStateBackend<int> backend, IValueState<int> state, int start, int end, Func<int, int> getValue)
    {
        for (int key = start; key < end; key++)
        {
            backend.SetCurrentKey(key);
            state.Update(getValue(key));
        }
    }

    /// <summary>Restores the snapshot, and checks the state "test" of the keys 0, 1, and so on.</summary>
    private void CheckValues(
        IRunnableFuture<SnapshotResult<IKeyedStateHandle>> snapshot, IEnumerable<int> expected)
    {
        using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(
            IntSerializer.Instance, snapshot.Task.GetAwaiter().GetResult().JobManagerOwnedSnapshot);
        IValueState<int> state = GetState(backend, new ValueStateDescriptor<int>("test"));
        Assert.Equal(expected.Count(), NumEntries(backend));
        Assert.Equal(
            expected,
            Enumerable.Range(0, expected.Count()).Select(key =>
            {
                backend.SetCurrentKey(key);
                return state.Value();
            }));
    }

    [Fact]
    public void TestAsyncSnapshot()
    {
        using var reached = new ManualResetEventSlim();
        var streamFactory = new BlockingStreamFactory { Reached = reached };
        using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance);
        IValueState<int> state = GetState(backend, new ValueStateDescriptor<int>("test"));
        SetValues(backend, state, 0, 10, i => i);

        IRunnableFuture<SnapshotResult<IKeyedStateHandle>> snapshot = StartSnapshot(backend, streamFactory);
        TestThread runner = TestThread.Start(snapshot.Run);
        SetValues(backend, state, 0, 20, i =>
        {
            if (i == 10)
            {
                reached.Wait();
            }

            return i + 1;
        });
        runner.Sync();

        // test isolation
        for (int i = 0; i < 20; i++)
        {
            backend.SetCurrentKey(i);
            Assert.Equal(i + 1, state.Value());
        }

        CheckValues(snapshot, Enumerable.Range(0, 10));
    }

    [Fact]
    public void TestAsyncSnapshotCancellation()
    {
        using var reached = new ManualResetEventSlim();
        using var continueWriting = new ManualResetEventSlim();
        var streamFactory = new BlockingStreamFactory(10) { Reached = reached, Continue = continueWriting };

        using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance);
        IValueState<int> state = GetState(backend, new ValueStateDescriptor<int>("test"));
        SetValues(backend, state, 0, 10, i => i);

        IRunnableFuture<SnapshotResult<IKeyedStateHandle>> snapshot = StartSnapshot(backend, streamFactory);
        TestThread runner = TestThread.Start(snapshot.Run);

        // wait until the code reached some stream write
        reached.Wait();

        // close the backend to see if the close is propagated to the stream
        Close(backend);
        Assert.True(Assert.Single(streamFactory.CreatedStreams).IsClosed);
        runner.Sync();

        Assert.Throws<TaskCanceledException>(() => snapshot.Task.GetAwaiter().GetResult());
    }

    [Fact]
    public void TestCheckConcurrencyProblemWhenPerformingCheckpointAsync()
    {
        using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance);
        var threads = new List<TestThread>();
        for (int i = 0; i < 10; i++)
        {
            IValueState<int> state = GetState(backend, new ValueStateDescriptor<int>("id" + i));
            backend.SetCurrentKey(i);
            state.Update(i);
            IRunnableFuture<SnapshotResult<IKeyedStateHandle>> snapshot =
                StartSnapshot(backend, StreamFactory);
            threads.Add(TestThread.Start(() =>
            {
                snapshot.Run();
                snapshot.Task.GetAwaiter().GetResult();
            }));
        }

        threads.ForEach(thread => thread.Sync());
    }

    // ------------------------------------------------------------------------
    //  all keys
    // ------------------------------------------------------------------------

    /// <summary>Since getting the keys doesn't support concurrent modification and
    /// <see cref="IKeyedStateBackend{TKey}.ApplyToAllKeys"/> relies on it to get keys from backend, we need
    /// this unit test to verify the concurrent modification.</summary>
    [Fact]
    public void TestConcurrentModificationWithApplyToAllKeys()
    {
        using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance);
        var descriptor = new ListStateDescriptor<string>("foo");
        IListState<string> listState = GetState(backend, descriptor);
        for (int i = 0; i < 100; i++)
        {
            backend.SetCurrentKey(i);
            listState.Add("Hello" + i);
        }

        int ApplyToAllKeys(Action<int, IListState<string>> action)
        {
            var function = new KeyedStateFunction(action);
            backend.ApplyToAllKeys(Void, VoidSerializer, descriptor, function);
            return function.Calls;
        }

        // valid state value
        Assert.Equal(100, ApplyToAllKeys((key, state) => Assert.Equal(["Hello" + key], state.Get()!)));

        // clear() with add()
        Assert.Equal(100, ApplyToAllKeys((key, state) =>
        {
            state.Add("Hello" + key);
            state.Clear();
            state.Add("Hello_" + key);
        }));
        Assert.Equal(100, ApplyToAllKeys((key, state) => Assert.Equal(["Hello_" + key], state.Get()!)));

        // clear state
        Assert.Equal(100, ApplyToAllKeys((_, state) => state.Clear()));

        // valid that state has been cleared
        Assert.Equal(0, ApplyToAllKeys((_, _) => { }));
        Assert.Equal(0, NumEntries(backend));
    }

    // ------------------------------------------------------------------------
    //  test types
    // ------------------------------------------------------------------------

    private sealed class KeyedStateFunction(Action<int, IListState<string>> action)
        : IKeyedStateFunction<int, IListState<string>>
    {
        public int Calls { get; private set; }

        public void Process(int key, IListState<string> state)
        {
            Calls++;
            action(key, state);
        }
    }

    private sealed class RecordingKeySelectionListener : IKeySelectionListener<int>
    {
        public List<int> Keys { get; } = [];

        public void KeySelected(int newKey) => Keys.Add(newKey);
    }

    private sealed class AppendingReduce : IReduceFunction<string>
    {
        public string Reduce(string value1, string value2) => value1 + "," + value2;
    }

    private sealed class SumReduce : IReduceFunction<long>
    {
        public long Reduce(long value1, long value2) => value1 + value2;
    }

    private sealed class MutableAggregatingAddingFunction : IAggregateFunction<long, MutableLong, long>
    {
        public MutableLong CreateAccumulator() => new();

        public MutableLong Add(long value, MutableLong accumulator)
        {
            accumulator.Value += value;
            return accumulator;
        }

        public long GetResult(MutableLong accumulator) => accumulator.Value;

        public MutableLong Merge(MutableLong a, MutableLong b)
        {
            a.Value += b.Value;
            return a;
        }
    }

    private sealed class ImmutableAggregatingAddingFunction : IAggregateFunction<long, long, long>
    {
        public long CreateAccumulator() => 0;

        public long Add(long value, long accumulator) => accumulator + value;

        public long GetResult(long accumulator) => accumulator;

        public long Merge(long a, long b) => a + b;
    }

    /// <summary>Appends strings, but fails for the string "fail".</summary>
    private sealed class FailingAggregateFunction : IAggregateFunction<string, string, string>
    {
        public string CreateAccumulator() => "";

        public string Add(string value, string accumulator) =>
            value == "fail" ? throw new FormatException("expected") : accumulator + value;

        public string GetResult(string accumulator) => accumulator;

        public string Merge(string a, string b) => a + b;
    }

    /// <summary>
    /// This test verifies that all <see cref="IStateSnapshotTransformer{T}"/>s are only used by one thread,
    /// also if two snapshots run at the same time.
    ///
    /// <para>Unlike Java's test, this one also checks that all elements reach the transformers.</para>
    /// </summary>
    [Fact]
    public void TestNonConcurrentSnapshotTransformerAccess()
    {
        using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance);
        var transformFactory = new SingleThreadAccessCheckingSnapshotTransformFactory<string>();
        var random = new Random(1);

        var valueState = (IInternalValueState<int, VoidNamespace, string>)backend.CreateOrUpdateInternalState(
            VoidSerializer,
            new ValueStateDescriptor<string>("TestValueState", StringSerializer.Instance),
            transformFactory);
        valueState.SetCurrentNamespace(Void);
        CheckSnapshots(() => valueState.Update(GetRandomString()));

        var listState = (IInternalListState<int, VoidNamespace, string>)backend.CreateOrUpdateInternalState(
            VoidSerializer,
            new ListStateDescriptor<string>("TestListState", StringSerializer.Instance),
            transformFactory);
        listState.SetCurrentNamespace(Void);
        CheckSnapshots(() => AddRandomElements(() => listState.Add(GetRandomString())));

        var mapState =
            (IInternalMapState<int, VoidNamespace, string, string>)backend.CreateOrUpdateInternalState(
                VoidSerializer,
                new MapStateDescriptor<string, string>(
                    "TestMapState", StringSerializer.Instance, StringSerializer.Instance),
                transformFactory);
        mapState.SetCurrentNamespace(Void);
        CheckSnapshots(() => AddRandomElements(() => mapState.Put(GetRandomString(), GetRandomString())));

        string GetRandomString() => StringUtils.GetRandomString(random, 5, 10);

        void AddRandomElements(Action add)
        {
            int length = random.Next(10);
            for (int i = 0; i < length; i++)
            {
                add();
            }
        }

        void CheckSnapshots(Action setToRandomValue)
        {
            for (int i = 0; i < 100; i++)
            {
                backend.SetCurrentKey(i);
                setToRandomValue();
            }

            int numberOfCalls = transformFactory.NumberOfCalls;
            IRunnableFuture<SnapshotResult<IKeyedStateHandle>>[] snapshots =
                [StartSnapshot(backend, StreamFactory), StartSnapshot(backend, StreamFactory)];
            TestThread[] runners = [.. snapshots.Select(snapshot => TestThread.Start(snapshot.Run))];
            Array.ForEach(runners, runner => runner.Sync());
            Assert.All(
                snapshots,
                snapshot => Assert.NotNull(
                    FutureUtils.RunIfNotDoneAndGet(snapshot)!.JobManagerOwnedSnapshot));
            Assert.True(transformFactory.NumberOfCalls >= numberOfCalls + 200);
        }
    }

    private sealed class SingleThreadAccessCheckingSnapshotTransformFactory<T>
        : IStateSnapshotTransformFactory<T>
    {
        private readonly SingleThreadAccessChecker _singleThreadAccessChecker = new();
        private int _numberOfCalls;

        /// <summary>How many elements the transformers have seen.</summary>
        public int NumberOfCalls => Volatile.Read(ref _numberOfCalls);

        public IStateSnapshotTransformer<T> CreateForDeserializedState()
        {
            _singleThreadAccessChecker.CheckSingleThreadAccess();
            return new Transformer(this);
        }

        private sealed class Transformer(SingleThreadAccessCheckingSnapshotTransformFactory<T> factory)
            : IStateSnapshotTransformer<T>
        {
            private readonly SingleThreadAccessChecker _singleThreadAccessChecker = new();

            public bool FilterOrTransform(ref T value)
            {
                _singleThreadAccessChecker.CheckSingleThreadAccess();
                Interlocked.Increment(ref factory._numberOfCalls);
                return true;
            }
        }
    }

    private sealed class SingleThreadAccessChecker
    {
        private Thread? _currentThread;

        public void CheckSingleThreadAccess()
        {
            Thread? currentThread = Interlocked.CompareExchange(
                ref _currentThread, Thread.CurrentThread, null);
            Assert.True(
                currentThread is null || currentThread == Thread.CurrentThread,
                "Concurrent access from another thread");
        }
    }

    public class MutableLong
    {
        public long Value { get; set; }
    }

    public record TestPojo
    {
        public string? StrField { get; set; }

        public int IntField { get; set; }

        public TestNestedPojoClassA? FieldA { get; set; }

        public TestNestedPojoClassB? FieldB { get; set; }
    }

    public record TestNestedPojoClassA
    {
        public double DoubleField { get; set; }

        public int IntField { get; set; }
    }

    public record TestNestedPojoClassB
    {
        public double DoubleField { get; set; }

        public string? StrField { get; set; }
    }

    /// <summary>A serializer that does not support null, like many of Flink's own ones.</summary>
    private sealed class NullUnsafeTypeSerializer : TypeSerializerSingleton<string>
    {
        private readonly StringSerializer _serializer = StringSerializer.Instance;

        public override bool IsImmutableType => true;

        public override int Length => _serializer.Length;

        public override string CreateInstance() => _serializer.CreateInstance();

        public override string Copy(string from) => _serializer.Copy(from);

        public override string Copy(string from, string reuse) => _serializer.Copy(from, reuse);

        public override void Serialize(string record, IDataOutputView target)
        {
            ArgumentNullException.ThrowIfNull(record);
            _serializer.Serialize(record, target);
        }

        public override string Deserialize(IDataInputView source) => _serializer.Deserialize(source);

        public override string Deserialize(string reuse, IDataInputView source) => Deserialize(source);

        public override void Copy(IDataInputView source, IDataOutputView target) =>
            _serializer.Copy(source, target);

        public override TypeSerializerSnapshot<string> SnapshotConfiguration() =>
            _serializer.SnapshotConfiguration();
    }
}
