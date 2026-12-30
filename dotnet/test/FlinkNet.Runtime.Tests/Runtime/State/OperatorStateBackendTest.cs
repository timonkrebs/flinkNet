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
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Core.Fs;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Hashmap;
using FlinkNet.Runtime.State.Storage;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Runtime.State;

/// <summary>
/// Tests for the <see cref="DefaultOperatorStateBackend"/>.
///
/// <para>PORT NOTE: Java's tests use Java serialization, which the port does not have. Snapshots in merged
/// files are not ported yet.</para>
/// </summary>
public class OperatorStateBackendTest : AbstractStateBackendTest
{
    protected override IStateBackend GetStateBackend() => new HashMapStateBackend();

    protected override ICheckpointStorage GetCheckpointStorage() => new JobManagerCheckpointStorage();

    [Fact]
    public void TestCreateOnAbstractStateBackend()
    {
        using IOperatorStateBackend backend = CreateOperatorStateBackend();
        Assert.Empty(backend.GetRegisteredStateNames());
        Assert.Empty(backend.GetRegisteredBroadcastStateNames());
    }

    /// <summary>PORT NOTE: Java checks this with a type that is registered for Kryo.</summary>
    [Fact]
    public void TestRegisterStatesWithoutTypeSerializer()
    {
        ExecutionConfig = new ExecutionConfig();
        ExecutionConfig.EnableObjectReuse();
        using IOperatorStateBackend backend = CreateOperatorStateBackend();
        Assert.Same(ExecutionConfig, ((DefaultOperatorStateBackend)backend).ExecutionConfig);
        IListState<MutableType> listState = backend.GetListState(
            new ListStateDescriptor<MutableType>("test"));
        IListState<string> listState2 = backend.GetListState(new ListStateDescriptor<string>("test2"));
        Assert.Equal(["test", "test2"], backend.GetRegisteredStateNames().Order());
        Assert.Empty(listState.Get()!);
        Assert.Empty(listState2.Get()!);
        listState2.Add("kevin");
        listState2.Add("sunny");
        Assert.Equal(["kevin", "sunny"], listState2.Get());
    }

    [Fact]
    public void TestRegisterStates()
    {
        using IOperatorStateBackend backend = CreateOperatorStateBackend();
        var descriptor1 = new ListStateDescriptor<int>("test1");
        var descriptor2 = new ListStateDescriptor<int>("test2");
        var descriptor3 = new ListStateDescriptor<int>("test3");

        IListState<int> listState1 = backend.GetListState(descriptor1);
        Assert.Single(backend.GetRegisteredStateNames());
        Assert.Empty(listState1.Get()!);
        listState1.Add(42);
        listState1.Add(4711);
        Assert.Equal([42, 4711], listState1.Get());

        IListState<int> listState2 = backend.GetListState(descriptor2);
        Assert.Equal(2, backend.GetRegisteredStateNames().Count);
        listState2.Add(7);
        listState2.Add(13);
        listState2.Add(23);
        Assert.Equal([7, 13, 23], listState2.Get());

        IListState<int> listState3 = backend.GetUnionListState(descriptor3);
        Assert.Equal(3, backend.GetRegisteredStateNames().Count);
        listState3.Add(17);
        listState3.Add(3);
        listState3.Add(123);
        Assert.Equal([17, 3, 123], listState3.Get());

        IListState<int> listState1b = backend.GetListState(descriptor1);
        listState1b.Add(123);
        Assert.Equal([42, 4711, 123], listState1b.Get());
        Assert.Equal([42, 4711, 123], listState1.Get());

        Assert.Throws<InvalidOperationException>(() => backend.GetUnionListState(descriptor2));
        Assert.Throws<InvalidOperationException>(() => backend.GetListState(descriptor3));
    }

    /// <summary>Not in Java: the methods to change a list.</summary>
    [Fact]
    public void TestListStateAPIs()
    {
        using IOperatorStateBackend backend = CreateOperatorStateBackend();
        IListState<string> state = backend.GetListState(new ListStateDescriptor<string>("test"));
        state.AddAll(["a", "b"]);
        state.AddAll([]);
        Assert.Equal(["a", "b"], state.Get());
        state.Update(["c"]);
        Assert.Equal(["c"], state.Get());
        Assert.Throws<ArgumentNullException>(() => state.Add(null!));
        Assert.Throws<ArgumentNullException>(() => state.AddAll(null!));
        Assert.Throws<ArgumentNullException>(() => state.AddAll([null!]));
        Assert.Equal(["c"], state.Get());
        state.Clear();
        Assert.Empty(state.Get()!);
    }

    /// <summary>Not in Java: a state can't be accessed with another type, and each one needs its own name. In
    /// Java, a snapshot can't be restored if a list and a broadcast state have the same name.</summary>
    [Fact]
    public void TestSameNameForOtherState()
    {
        using IOperatorStateBackend backend = CreateOperatorStateBackend();
        backend.GetListState(new ListStateDescriptor<int>("list"));
        backend.GetBroadcastState(new MapStateDescriptor<int, string>("broadcast"));
        Assert.Throws<InvalidOperationException>(
            () => backend.GetListState(new ListStateDescriptor<string>("list")));
        Assert.Throws<InvalidOperationException>(
            () => backend.GetBroadcastState(new MapStateDescriptor<int, int>("broadcast")));
        var exception = Assert.Throws<InvalidOperationException>(
            () => backend.GetListState(new ListStateDescriptor<int>("broadcast")));
        Assert.Equal(
            "The name 'broadcast' is already used for a broadcast state. Each state of an operator needs its "
                + "own name.",
            exception.Message);
        exception = Assert.Throws<InvalidOperationException>(
            () => backend.GetBroadcastState(new MapStateDescriptor<int, int>("list")));
        Assert.Contains("already used for a list state", exception.Message);

        // Also if the other state was restored, but not accessed yet
        using IOperatorStateBackend restored = CreateOperatorStateBackend(RunSnapshot(backend));
        Assert.Throws<InvalidOperationException>(
            () => restored.GetListState(new ListStateDescriptor<int>("broadcast")));
        Assert.Throws<InvalidOperationException>(
            () => restored.GetBroadcastState(new MapStateDescriptor<int, int>("list")));
        Assert.Empty(restored.GetListState(new ListStateDescriptor<int>("list")).Get()!);
    }

    /// <summary>PORT NOTE: Java also checks the class loader.</summary>
    [Fact]
    public void TestCorrectClassLoaderUsedOnSnapshot()
    {
        using IOperatorStateBackend backend = CreateOperatorStateBackend();
        var serializer = new CountingIntSerializer();
        backend.GetListState(new ListStateDescriptor<int>("test", serializer)).Add(42);
        var keySerializer = new CountingIntSerializer();
        var valueSerializer = new CountingIntSerializer();
        backend.GetBroadcastState(
            new MapStateDescriptor<int, int>("test-broadcast", keySerializer, valueSerializer))
            .PutAll(new Dictionary<int, int> { [1] = 2, [3] = 4, [5] = 6 });
        RunSnapshot(backend);

        // make sure that the copy method has been called
        Assert.Equal(1, serializer.Copies);
        Assert.Equal(3, keySerializer.Copies);
        Assert.Equal(3, valueSerializer.Copies);
    }

    [Fact]
    public void TestSnapshotEmpty()
    {
        using IOperatorStateBackend backend = CreateOperatorStateBackend();
        Assert.Null(RunSnapshot(backend));
    }

    [Fact]
    public void TestSnapshotBroadcastStateWithEmptyOperatorState()
    {
        var descriptor = new MapStateDescriptor<int, int>("test-broadcast");
        var expected = new Dictionary<int, int> { [1] = 2, [3] = 4, [5] = 6 };
        IOperatorStateHandle snapshot;
        using (IOperatorStateBackend backend = CreateOperatorStateBackend())
        {
            backend.GetBroadcastState(descriptor).PutAll(expected);
            snapshot = RunSnapshot(backend)!;
        }

        Action<IBroadcastState<int, int>>[] changes =
        [
            // remove an element from both expected and stored state.
            state =>
            {
                state.Remove(1);
                expected.Remove(1);
            },

            // remove all elements from both expected and stored state.
            state =>
            {
                state.Clear();
                expected.Clear();
            },
            _ => { },
        ];
        foreach (Action<IBroadcastState<int, int>> change in changes)
        {
            using IOperatorStateBackend backend = CreateOperatorStateBackend(snapshot);
            IBroadcastState<int, int> state = backend.GetBroadcastState(descriptor);
            Assert.Equal(expected, state.Entries().ToDictionary(entry => entry.Key, entry => entry.Value));
            Assert.Equal(
                expected, state.ImmutableEntries().ToDictionary(entry => entry.Key, entry => entry.Value));
            change(state);
            snapshot.DiscardState();
            snapshot = RunSnapshot(backend)!;
        }
    }

    [Fact]
    public void TestSnapshotRestoreSync()
    {
        IOperatorStateHandle snapshot;
        using (IOperatorStateBackend backend = CreateOperatorStateBackend())
        {
            FillStates(backend, i => i);
            snapshot = RunSnapshot(backend)!;
        }

        CheckStates(snapshot, (int i) => i);
    }

    /// <summary>Adds elements to three lists and three maps.</summary>
    private static void FillStates<T>(IOperatorStateBackend backend, Func<int, T> create)
        where T : notnull
    {
        backend.GetListState(new ListStateDescriptor<T>("test1")).AddAll([create(42), create(4711)]);
        backend.GetListState(new ListStateDescriptor<T>("test2")).AddAll([create(7), create(13), create(23)]);
        backend.GetUnionListState(new ListStateDescriptor<T>("test3"))
            .AddAll([create(17), create(18), create(19), create(20)]);
        IBroadcastState<T, T> broadcastState = backend.GetBroadcastState(
            new MapStateDescriptor<T, T>("test4"));
        broadcastState.Put(create(1), create(2));
        broadcastState.Put(create(2), create(5));
        backend.GetBroadcastState(new MapStateDescriptor<T, T>("test5")).Put(create(2), create(5));
        backend.GetBroadcastState(new MapStateDescriptor<T, T>("test6"));
    }

    /// <summary>Restores a snapshot, and checks that it has the elements of
    /// <see cref="FillStates"/>.</summary>
    private void CheckStates<T>(IOperatorStateHandle snapshot, Func<int, T> create)
        where T : notnull
    {
        using IOperatorStateBackend backend = CreateOperatorStateBackend(snapshot);
        for (int i = 0; i < 2; i++)
        {
            Assert.Equal(["test1", "test2", "test3"], backend.GetRegisteredStateNames().Order());
            Assert.Equal(["test4", "test5", "test6"], backend.GetRegisteredBroadcastStateNames().Order());
            Assert.Equal(
                [create(42), create(4711)], backend.GetListState(new ListStateDescriptor<T>("test1")).Get());
            Assert.Equal(
                [create(7), create(13), create(23)],
                backend.GetListState(new ListStateDescriptor<T>("test2")).Get());
            Assert.Equal(
                [create(17), create(18), create(19), create(20)],
                backend.GetUnionListState(new ListStateDescriptor<T>("test3")).Get());
            Assert.Equal(
                [new(create(1), create(2)), new(create(2), create(5))],
                backend.GetBroadcastState(new MapStateDescriptor<T, T>("test4")).Entries());
            Assert.Equal(
                [new(create(2), create(5))],
                backend.GetBroadcastState(new MapStateDescriptor<T, T>("test5")).Entries());
            Assert.Empty(backend.GetBroadcastState(new MapStateDescriptor<T, T>("test6")).Entries());
        }
    }

    [Fact]
    public void TestSnapshotRestoreAsync()
    {
        using var reached = new ManualResetEventSlim();
        using var continueWriting = new ManualResetEventSlim();
        using DefaultOperatorStateBackend backend = CreateAsyncBackend();
        FillStates(backend, i => new MutableType { Value = i });
        IRunnableFuture<SnapshotResult<IOperatorStateHandle>> snapshot =
            StartSnapshot(backend, reached, continueWriting, out _);
        TestThread thread = TestThread.Start(snapshot.Run);

        // wait until the async checkpoint is in the write code, then continue
        reached.Wait();

        // do some mutations to the state, to test if our snapshot will NOT reflect them
        backend.GetListState(new ListStateDescriptor<MutableType>("test1")).Add(
            new MutableType { Value = 77 });
        backend.GetBroadcastState(new MapStateDescriptor<MutableType, MutableType>("test4"))
            .Put(new MutableType { Value = 32 }, new MutableType { Value = 97 });
        int n = 0;
        foreach (MutableType element in backend.GetListState(
            new ListStateDescriptor<MutableType>("test2")).Get()!)
        {
            if (++n == 2)
            {
                // allow the write code to continue, so that we could do changes while state is written in
                // parallel.
                continueWriting.Set();
            }

            element.Value += 10;
        }

        backend.GetUnionListState(new ListStateDescriptor<MutableType>("test3")).Clear();
        backend.GetBroadcastState(new MapStateDescriptor<MutableType, MutableType>("test5")).Clear();
        backend.GetListState(new ListStateDescriptor<MutableType>("test7"));

        thread.Sync();
        CheckStates(
            FutureUtils.RunIfNotDoneAndGet(snapshot)!.JobManagerOwnedSnapshot!,
            i => new MutableType { Value = i });
    }

    private static DefaultOperatorStateBackend CreateAsyncBackend() =>
        new DefaultOperatorStateBackendBuilder(new ExecutionConfig(), true, [], new()).Build();

    /// <summary>Starts a snapshot that waits at the start of the file.</summary>
    private static IRunnableFuture<SnapshotResult<IOperatorStateHandle>> StartSnapshot(
        IOperatorStateBackend backend,
        ManualResetEventSlim reached,
        ManualResetEventSlim continueWriting,
        out BlockingStreamFactory streamFactory)
    {
        streamFactory = new BlockingStreamFactory { Reached = reached, Continue = continueWriting };
        return backend.Snapshot(1, 1, streamFactory, CheckpointOptions.ForCheckpointWithDefaultLocation());
    }

    /// <summary>PORT NOTE: these are <c>testSnapshotAsyncClose</c> and <c>testSnapshotAsyncCancel</c> in
    /// Java.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestSnapshotAsyncClose(bool cancel)
    {
        using var reached = new ManualResetEventSlim();
        using var continueWriting = new ManualResetEventSlim();
        using DefaultOperatorStateBackend backend = CreateAsyncBackend();
        FillStates(backend, i => new MutableType { Value = i });
        IRunnableFuture<SnapshotResult<IOperatorStateHandle>> snapshot =
            StartSnapshot(backend, reached, continueWriting, out BlockingStreamFactory streamFactory);
        TestThread thread = TestThread.Start(snapshot.Run);

        // wait until the async checkpoint is in the write code, then continue
        reached.Wait();
        if (cancel)
        {
            // cancel the future, which should close the underlying stream
            snapshot.Cancel();
        }
        else
        {
            backend.Close();
        }

        Assert.True(Assert.Single(streamFactory.CreatedStreams).IsClosed);
        thread.Sync();
        Assert.Throws<TaskCanceledException>(() => snapshot.Task.GetAwaiter().GetResult());
    }

    /// <summary>Not in Java: a snapshot is a copy, and only finished when it was run.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestSnapshotIsRunByCaller(bool asynchronous)
    {
        using DefaultOperatorStateBackend backend =
            new DefaultOperatorStateBackendBuilder(new ExecutionConfig(), asynchronous, [], new()).Build();
        FillStates(backend, i => new MutableType { Value = i });
        IRunnableFuture<SnapshotResult<IOperatorStateHandle>> snapshot = backend.Snapshot(
            1, 1, StreamFactory, CheckpointOptions.ForCheckpointWithDefaultLocation());
        Assert.Equal(!asynchronous, snapshot.Task.IsCompleted);
        backend.GetListState(new ListStateDescriptor<MutableType>("test1")).Clear();
        CheckStates(
            FutureUtils.RunIfNotDoneAndGet(snapshot)!.JobManagerOwnedSnapshot!,
            i => new MutableType { Value = i });
    }

    /// <summary>Not in Java: a backend that is disposed of stops its snapshots, and has no state any
    /// more.</summary>
    [Fact]
    public void TestDispose()
    {
        using var reached = new ManualResetEventSlim();
        using var continueWriting = new ManualResetEventSlim();
        DefaultOperatorStateBackend backend = CreateAsyncBackend();
        FillStates(backend, i => new MutableType { Value = i });
        IRunnableFuture<SnapshotResult<IOperatorStateHandle>> snapshot =
            StartSnapshot(backend, reached, continueWriting, out BlockingStreamFactory streamFactory);
        TestThread thread = TestThread.Start(snapshot.Run);
        reached.Wait();

        backend.Dispose();
        Assert.True(Assert.Single(streamFactory.CreatedStreams).IsClosed);
        thread.Sync();
        Assert.True(snapshot.Task.IsCanceled);
        Assert.Empty(backend.GetRegisteredStateNames());
        Assert.Empty(backend.GetRegisteredBroadcastStateNames());
        Assert.Throws<IOException>(() => RunSnapshot(backend));
        backend.Dispose();
    }

    /// <summary>Not in Java: a restore closes what it opens, and can be stopped at any time by closing the
    /// registry.</summary>
    [Fact]
    public void TestStreamsOfRestoreAreClosed()
    {
        IOperatorStateHandle NewSnapshot()
        {
            using IOperatorStateBackend backend = CreateOperatorStateBackend();
            FillStates(backend, i => i);
            return RunSnapshot(backend)!;
        }

        var registry = new CloseableRegistry();
        int reads = 0;
        int stopAfter = int.MaxValue;
        var streams = new List<ObservedInputStream>();

        void OnRead()
        {
            Assert.Equal(1, registry.NumberOfRegisteredCloseables);
            Assert.All(streams.SkipLast(1), stream => Assert.Equal(1, stream.Closed));
            if (++reads == stopAfter)
            {
                registry.Dispose();
            }
        }

        IOperatorStateHandle[] snapshots =
        [
            .. new[] { NewSnapshot(), NewSnapshot() }.Cast<OperatorStreamStateHandle>().Select(
                handle => new OperatorStreamStateHandle(
                    handle.StateNameToPartitionOffsets,
                    new ObservedStateHandle(handle.DelegateStateHandle, OnRead, streams.Add))),
        ];
        using (IOperatorStateBackend backend = CreateOperatorStateBackend(registry, snapshots))
        {
            Assert.Equal(6, backend.GetListState(new ListStateDescriptor<int>("test2")).Get()!.Count());
        }

        Assert.Equal(0, registry.NumberOfRegisteredCloseables);
        Assert.False(registry.IsClosed);
        Assert.Equal(2, streams.Count);
        Assert.All(streams, stream => Assert.Equal(1, stream.Closed));

        // stop at each point
        int allReads = reads;
        Assert.InRange(allReads, 4, 2000);
        for (stopAfter = 1; stopAfter < allReads; stopAfter++)
        {
            reads = 0;
            registry = new CloseableRegistry();
            streams.Clear();
            var exception = Assert.Throws<BackendBuildingException>(
                () => CreateOperatorStateBackend(registry, snapshots));
            Assert.IsType<IOException>(exception.InnerException);
            Assert.Equal(stopAfter, reads);
            Assert.All(streams, stream => Assert.Equal(1, stream.Closed));
        }
    }

    /// <summary>Not in Java, where this is only tested with whole jobs: the state of two instances is
    /// distributed to another number of them.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(15)]
    public void TestRedistribution(int newParallelism)
    {
        var snapshots = new List<IOperatorStateHandle[]>();
        for (int i = 0; i < 2; i++)
        {
            using IOperatorStateBackend backend = CreateOperatorStateBackend();
            backend.GetUnionListState(new ListStateDescriptor<string>("union")).AddAll(["a" + i, "b" + i]);
            backend.GetListState(new ListStateDescriptor<int>("list"))
                .AddAll([.. Enumerable.Range(10 * i, 5 + i)]);

            // it has the same content in all instances, and comes after the lists in a file
            backend.GetBroadcastState(new MapStateDescriptor<string, int>("broadcast")).Put("key", 7);
            snapshots.Add([RunSnapshot(backend)!]);
        }

        var elements = new List<int>();
        foreach (IReadOnlyList<IOperatorStateHandle> state in RoundRobinOperatorStateRepartitioner.Instance
            .RepartitionState(snapshots, oldParallelism: 2, newParallelism))
        {
            using IOperatorStateBackend backend = CreateOperatorStateBackend([.. state]);
            List<int> list = [.. backend.GetListState(new ListStateDescriptor<int>("list")).Get()!];
            Assert.InRange(list.Count, 11 / newParallelism, (11 / newParallelism) + 1);
            elements.AddRange(list);

            // each instance gets all elements of a union list, even if their number stays the same
            Assert.Equal(
                ["a0", "b0", "a1", "b1"],
                backend.GetUnionListState(new ListStateDescriptor<string>("union")).Get());
            Assert.Equal(
                [new("key", 7)],
                backend.GetBroadcastState(new MapStateDescriptor<string, int>("broadcast")).Entries());
        }

        Assert.Equal([0, 1, 2, 3, 4, 10, 11, 12, 13, 14, 15], elements);
    }

    /// <summary>Not in Java: state can be read with another type of .NET that is saved in the same way, but
    /// not with a different one.</summary>
    [Fact]
    public void TestRestoreWithOtherType()
    {
        IOperatorStateHandle snapshot;
        using (IOperatorStateBackend backend = CreateOperatorStateBackend())
        {
            backend.GetListState(new ListStateDescriptor<int>("list")).AddAll([1, 2]);
            backend.GetUnionListState(new ListStateDescriptor<int>("union")).AddAll([3]);
            backend.GetBroadcastState(new MapStateDescriptor<int, int>("broadcast")).Put(4, 5);
            snapshot = RunSnapshot(backend)!;
        }

        var listDescriptor = new ListStateDescriptor<int?>("list");
        var unionDescriptor = new ListStateDescriptor<int?>("union");
        var broadcastDescriptor = new MapStateDescriptor<int, int?>("broadcast");
        for (int i = 0; i < 2; i++)
        {
            using IOperatorStateBackend backend = CreateOperatorStateBackend(snapshot);
            IListState<int?> list = backend.GetListState(listDescriptor);
            Assert.Equal([1, 2, .. Enumerable.Repeat<int?>(6, i)], list.Get());
            Assert.Equal([3], backend.GetUnionListState(unionDescriptor).Get());
            IBroadcastState<int, int?> broadcast = backend.GetBroadcastState(broadcastDescriptor);
            Assert.Equal([new(4, 5)], broadcast.Entries());

            // from now on, the state has this type
            Assert.Same(list, backend.GetListState(listDescriptor));
            Assert.Same(broadcast, backend.GetBroadcastState(broadcastDescriptor));
            Assert.Throws<InvalidOperationException>(
                () => backend.GetListState(new ListStateDescriptor<int>("list")));
            Assert.Throws<InvalidOperationException>(
                () => backend.GetBroadcastState(new MapStateDescriptor<int, int>("broadcast")));
            list.Add(6);
            snapshot = RunSnapshot(backend)!;
        }

        using (IOperatorStateBackend backend = CreateOperatorStateBackend(snapshot))
        {
            var exception = Assert.Throws<StateMigrationException>(
                () => backend.GetListState(new ListStateDescriptor<string>("list")));
            Assert.StartsWith(
                "The new state serializer for operator state must not be incompatible with the old one",
                exception.Message);
            foreach (Action access in new Action[]
            {
                () => backend.GetBroadcastState(new MapStateDescriptor<int, string>("broadcast")),
                () => backend.GetBroadcastState(new MapStateDescriptor<string, int>("broadcast")),
            })
            {
                exception = Assert.Throws<StateMigrationException>(access);
                Assert.StartsWith(
                    "The new key and value serializers for broadcast state must not be incompatible",
                    exception.Message);
            }

            // it can't be distributed in another way either
            Assert.Throws<InvalidOperationException>(() => backend.GetUnionListState(listDescriptor));
            Assert.Throws<InvalidOperationException>(
                () => backend.GetListState(new ListStateDescriptor<int>("broadcast")));
            Assert.Equal([1, 2, 6, 6], backend.GetListState(listDescriptor).Get());
        }
    }

    /// <summary>Not in Java: several descriptors for the asynchronous state API are not supported
    /// yet.</summary>
    [Fact]
    public void TestAsyncStateNotSupported()
    {
        using IOperatorStateBackend backend = CreateOperatorStateBackend();
        Assert.Throws<NotSupportedException>(
            () => backend.GetListState(
                new FlinkNet.Api.Common.State.V2.ListStateDescriptor<int>("test", IntSerializer.Instance)));
    }

    public class MutableType : IEquatable<MutableType>
    {
        public int Value { get; set; }

        public bool Equals(MutableType? other) => Value == other?.Value;

        public override bool Equals(object? obj) => Equals(obj as MutableType);

        public override int GetHashCode() => Value;
    }

    /// <summary>Counts the copies.</summary>
    private sealed class CountingIntSerializer : TypeSerializer<int>
    {
        private readonly IntSerializer _serializer = IntSerializer.Instance;

        public int Copies { get; private set; }

        // otherwise the copy method won't be called for the deepCopy operation
        public override bool IsImmutableType => false;

        public override int Length => _serializer.Length;

        public override TypeSerializer<int> Duplicate() => this;

        public override int CreateInstance() => 0;

        public override int Copy(int from)
        {
            Copies++;
            return from;
        }

        public override int Copy(int from, int reuse) => Copy(from);

        public override void Serialize(int record, IDataOutputView target) =>
            _serializer.Serialize(record, target);

        public override int Deserialize(IDataInputView source) => _serializer.Deserialize(source);

        public override int Deserialize(int reuse, IDataInputView source) => Deserialize(source);

        public override void Copy(IDataInputView source, IDataOutputView target) =>
            _serializer.Copy(source, target);

        public override bool Equals(object? obj) => obj is CountingIntSerializer;

        public override int GetHashCode() => GetType().GetHashCode();

        public override TypeSerializerSnapshot<int> SnapshotConfiguration() =>
            _serializer.SnapshotConfiguration();
    }
}
