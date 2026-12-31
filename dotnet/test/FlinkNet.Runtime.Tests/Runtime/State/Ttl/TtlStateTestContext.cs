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
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Internal;
using Xunit;

namespace FlinkNet.Tests.Runtime.State.Ttl;

/// <summary>
/// Test context for a kind of state that expires.
///
/// <para>PORT NOTE: Java has a class for each kind of state, whose type is only known by the test. The tests
/// of the port just tell which of three updates to do, and which result is expected.</para>
/// </summary>
/// <param name="name">Name of the context, and the state.</param>
public abstract class TtlStateTestContext(string name)
{
    /// <summary>An update, and its expected result in a certain situation.</summary>
    public enum TestValue
    {
        /// <summary>The first update, of empty state.</summary>
        Empty,

        /// <summary>The second update, before the first one has expired.</summary>
        Unexpired,

        /// <summary>The third update, after the others have expired.</summary>
        Expired,
    }

    /// <summary>Creates the contexts of all kinds of state.</summary>
    public static IReadOnlyDictionary<string, Func<TtlStateTestContext>> All { get; } =
        new Func<TtlStateTestContext>[]
        {
            () => new TtlValueStateTestContext(),
            () => new TtlListStateTestContext<int>("TtlFixedLenElemListState", i => i),
            () => new TtlListStateTestContext<string>("TtlNonFixedLenElemListState", i => i.ToString("D")),
            () => new TtlListStateTestContext<TestPojo>(
                "TtlListStateWithPojo", i => new TestPojo { Value = i }),
            () => new TtlMapStateAllEntriesTestContext(),
            () => new TtlMapStatePerElementTestContext("TtlMapStatePerElement", ["1", "2", "3"]),
            () => new TtlMapStatePerElementTestContext("TtlMapStatePerNullElement", [null, null, null]),
            () => new TtlAggregatingStateTestContext(),
            () => new TtlReducingStateTestContext(),
        }.ToDictionary(create => create().Name);

    /// <summary>The name of the context, and the state.</summary>
    public string Name => name;

    /// <summary>Whether the state of several namespaces can be merged.</summary>
    public virtual bool IsMerging => false;

    /// <summary>Creates the state.</summary>
    /// <param name="backend">Keeps the state.</param>
    /// <param name="ttlConfig">When the state expires, or null if it does not.</param>
    public abstract void CreateState(IKeyedStateBackend<string> backend, StateTtlConfig? ttlConfig);

    public abstract void SetCurrentNamespace(string ns);

    public abstract void Clear();

    public abstract void Update(TestValue value);

    /// <summary>Checks the state. If the value is null, the state has to be empty.</summary>
    public abstract void AssertState(TestValue? expected);

    /// <summary>Adds random elements to the state, and returns them.</summary>
    public virtual int[] AddRandomElements(Random random) => throw new NotSupportedException();

    /// <summary>Merges namespaces.</summary>
    public virtual void MergeNamespaces(string target, string[] sources) => throw new NotSupportedException();

    /// <summary>Checks the state after a merge.</summary>
    /// <param name="unexpired">Elements that have not expired, but were added a while ago.</param>
    /// <param name="recent">Elements that were added recently.</param>
    /// <param name="namespaces">The number of merged namespaces.</param>
    public virtual void AssertMergedState(
        IEnumerable<int> unexpired, IEnumerable<int> recent, int namespaces) =>
        throw new NotSupportedException();

    /// <summary>A context whose state has a certain type.</summary>
    private abstract class TypedContext<TState, TValue>(string name) : TtlStateTestContext(name)
        where TState : IState
    {
        protected TState State { get; private set; } = default!;

        protected abstract StateDescriptor<TState, TValue> CreateDescriptor();

        public override void CreateState(IKeyedStateBackend<string> backend, StateTtlConfig? ttlConfig)
        {
            StateDescriptor<TState, TValue> descriptor = CreateDescriptor();
            if (ttlConfig is not null)
            {
                descriptor.EnableTimeToLive(ttlConfig);
            }

            State = backend.GetOrCreateKeyedState(StringSerializer.Instance, descriptor);
        }

        public override void SetCurrentNamespace(string ns) =>
            ((IInternalKvState<string, string, TValue>)State).SetCurrentNamespace(ns);

        public override void Clear() => State.Clear();
    }

    private sealed class TtlValueStateTestContext() : TypedContext<IValueState<long?>, long?>("TtlValueState")
    {
        private static readonly long[] Values = [11, 21, 31];

        protected override ValueStateDescriptor<long?> CreateDescriptor() => new(Name);

        public override void Update(TestValue value) => State.Update(Values[(int)value]);

        public override void AssertState(TestValue? expected) =>
            Assert.Equal(expected is { } value ? Values[(int)value] : null, State.Value());
    }

    private sealed class TtlListStateTestContext<T>(string name, Func<int, T> create)
        : TypedContext<IListState<T>, IList<T>>(name)
    {
        private readonly T[][] _values =
            [[create(5), create(7), create(10)], [create(8), create(9), create(11)], [create(1), create(4)]];

        public override bool IsMerging => true;

        protected override ListStateDescriptor<T> CreateDescriptor() => new(Name);

        public override void Update(TestValue value) => State.AddAll(_values[(int)value]);

        public override void AssertState(TestValue? expected) =>
            Assert.Equal(expected is { } value ? _values[(int)value] : [], State.Get());

        public override int[] AddRandomElements(Random random)
        {
            int[] elements = [.. Enumerable.Range(0, random.Next(5)).Select(_ => random.Next(100))];
            State.AddAll([.. elements.Select(create)]);
            return elements;
        }

        public override void MergeNamespaces(string target, string[] sources) =>
            ((IInternalListState<string, string, T>)State).MergeNamespaces(target, sources);

        // each element expires on its own
        public override void AssertMergedState(
            IEnumerable<int> unexpired, IEnumerable<int> recent, int namespaces) =>
            Assert.Equal(recent.Select(create), State.Get());
    }

    private abstract class TtlMapStateTestContext(string name)
        : TypedContext<IMapState<int, string?>, IDictionary<int, string?>>(name)
    {
        protected override MapStateDescriptor<int, string?> CreateDescriptor() =>
            new(Name, IntSerializer.Instance, (TypeSerializer<string?>)(object)StringSerializer.Instance);
    }

    private sealed class TtlMapStateAllEntriesTestContext() : TtlMapStateTestContext("TtlMapStateAllEntries")
    {
        private static readonly Dictionary<int, string?>[] Values =
        [
            new() { [3] = "3", [5] = "5", [23] = null, [10] = "10" },
            new() { [12] = "12", [24] = null, [7] = "7" },
            new() { [15] = "15", [25] = null, [4] = "4" },
        ];

        public override void Update(TestValue value) => State.PutAll(Values[(int)value]);

        public override void AssertState(TestValue? expected) => Assert.Equal(
            expected is { } value ? Values[(int)value] : [],
            State.Entries().ToDictionary(entry => entry.Key, entry => entry.Value));
    }

    private sealed class TtlMapStatePerElementTestContext(string name, string?[] values)
        : TtlMapStateTestContext(name)
    {
        private const int TestKey = 1;

        public override void Update(TestValue value) => State.Put(TestKey, values[(int)value]);

        public override void AssertState(TestValue? expected)
        {
            // PORT NOTE: Java's test calls these methods in another order. With OnReadAndWrite, or if expired
            // state is visible, each access can change the state.
            bool isContained =
                ((IInternalMapState<string, string, int, string?>)State).TryGetValue(
                    TestKey, out string? value);
            Assert.Equal(expected is not null, isContained);
            Assert.Equal(expected is { } expectedValue ? values[(int)expectedValue] : null, value);
        }
    }

    private sealed class TtlAggregatingStateTestContext()
        : TypedContext<IAggregatingState<int, string>, long>("TtlAggregatingState")
    {
        private const long DefaultAccumulator = 3;
        private static readonly int[] Values = [5, 7, 6];

        public override bool IsMerging => true;

        protected override AggregatingStateDescriptor<int, long, string> CreateDescriptor() =>
            new(Name, new Aggregate());

        public override void Update(TestValue value) => State.Add(Values[(int)value]);

        public override void AssertState(TestValue? expected) => Assert.Equal(
            expected switch
            {
                TestValue.Empty => "8",
                TestValue.Unexpired => "15",
                TestValue.Expired => "9",
                _ => null,
            },
            State.Get());

        public override int[] AddRandomElements(Random random)
        {
            int element = random.Next(1000);
            State.Add(element);
            return [element];
        }

        public override void MergeNamespaces(string target, string[] sources) =>
            ((IInternalAggregatingState<string, string, int, long, string>)State)
                .MergeNamespaces(target, sources);

        public override void AssertMergedState(
            IEnumerable<int> unexpired, IEnumerable<int> recent, int namespaces) =>
            Assert.Equal(
                (unexpired.Sum() + recent.Sum() + (namespaces * DefaultAccumulator)).ToString("D"),
                State.Get());

        private sealed class Aggregate : IAggregateFunction<int, long, string>
        {
            public long CreateAccumulator() => DefaultAccumulator;

            public long Add(int value, long accumulator) => accumulator + value;

            public string GetResult(long accumulator) => accumulator.ToString("D");

            public long Merge(long a, long b) => a + b;
        }
    }

    private sealed class TtlReducingStateTestContext()
        : TypedContext<IReducingState<int?>, int?>("TtlReducingState")
    {
        private static readonly int[] Values = [5, 7, 6];

        public override bool IsMerging => true;

        protected override ReducingStateDescriptor<int?> CreateDescriptor() => new(Name, new Reduce());

        public override void Update(TestValue value) => State.Add(Values[(int)value]);

        public override void AssertState(TestValue? expected) => Assert.Equal<int?>(
            expected switch
            {
                TestValue.Empty => 5,
                TestValue.Unexpired => 12,
                TestValue.Expired => 6,
                _ => null,
            },
            State.Get());

        public override int[] AddRandomElements(Random random)
        {
            int element = random.Next(1000);
            State.Add(element);
            return [element];
        }

        public override void MergeNamespaces(string target, string[] sources) =>
            ((IInternalReducingState<string, string, int?>)State).MergeNamespaces(target, sources);

        public override void AssertMergedState(
            IEnumerable<int> unexpired, IEnumerable<int> recent, int namespaces) =>
            Assert.Equal(unexpired.Sum() + recent.Sum(), State.Get());

        private sealed class Reduce : IReduceFunction<int?>
        {
            int? IReduceFunction<int?>.Reduce(int? value1, int? value2) => value1 + value2;
        }
    }

    public record TestPojo
    {
        public int Value { get; set; }
    }
}
