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
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Core.Fs;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Heap;
using FlinkNet.Runtime.State.Memory;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Runtime.State.Heap;

/// <summary>Tests that a snapshot of a <see cref="HeapSnapshotStrategy{TKey}"/>, or a savepoint, releases the
/// state at the end, however it ends. Otherwise, each change of the state would copy it. Not in
/// Java.</summary>
public class HeapSnapshotStrategyTest
{
    private readonly CopyOnWriteStateTable<int, int, int> _table;
    private readonly HeapSnapshotStrategy<int> _strategy;
    private readonly CloseableRegistry _registry = new();

    public HeapSnapshotStrategyTest()
    {
        KeyGroupRange keyGroupRange = KeyGroupRange.Of(0, 9);
        var keyContext = new InternalKeyContextImpl<int>(keyGroupRange, 10);
        _table = new CopyOnWriteStateTable<int, int, int>(
            keyContext,
            new RegisteredKeyValueStateBackendMetaInfo<int, int>(
                StateDescriptor.StateType.Value, "test", IntSerializer.Instance, IntSerializer.Instance),
            IntSerializer.Instance);
        for (int i = 0; i < 100; i++)
        {
            keyContext.SetCurrentKey(i);
            keyContext.SetCurrentKeyGroupIndex(KeyGroupRangeAssignment.AssignToKeyGroup(i, 10));
            _table.Put(0, i);
        }

        _strategy = new HeapSnapshotStrategy<int>(
            new Dictionary<string, StateTable<int>> { ["test"] = _table },
            new Dictionary<string, HeapPriorityQueueSnapshotRestoreWrapper>(),
            keyGroupRange,
            StateSerializerProvider.FromNewRegisteredSerializer(IntSerializer.Instance),
            10);
    }

    /// <summary>The number of key groups that belong to a snapshot.</summary>
    private int UsedKeyGroups => _table.State.Count(
        stateMap => ((CopyOnWriteStateMap<int, int, int>)stateMap).SnapshotVersions.Count > 0);

    private IRunnableFuture<SnapshotResult<IKeyedStateHandle>> StartSnapshot(
        bool isSavepoint, ICheckpointStreamFactory streamFactory)
    {
        ISnapshotStrategyRunner<IKeyedStateHandle> runner = isSavepoint
            ? new SnapshotStrategyRunner<IKeyedStateHandle, IFullSnapshotResources<int>>(
                "savepoint",
                new SavepointSnapshotStrategy<int>(_strategy.SyncPrepareResources(1)),
                _registry,
                SnapshotExecutionType.Asynchronous)
            : new SnapshotStrategyRunner<IKeyedStateHandle, HeapSnapshotResources<int>>(
                "snapshot", _strategy, _registry, SnapshotExecutionType.Asynchronous);
        IRunnableFuture<SnapshotResult<IKeyedStateHandle>> snapshot = runner.Snapshot(
            1, 1, streamFactory, CheckpointOptions.ForCheckpointWithDefaultLocation());
        Assert.Equal(10, UsedKeyGroups);
        return snapshot;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestReleasedAfterSuccess(bool isSavepoint)
    {
        IRunnableFuture<SnapshotResult<IKeyedStateHandle>> snapshot =
            StartSnapshot(isSavepoint, new MemCheckpointStreamFactory(100_000));
        snapshot.Run();
        Assert.True(snapshot.Task.IsCompletedSuccessfully);
        Assert.Equal(0, UsedKeyGroups);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestReleasedAfterFailure(bool isSavepoint)
    {
        IRunnableFuture<SnapshotResult<IKeyedStateHandle>> snapshot =
            StartSnapshot(isSavepoint, new FailingStreamFactory());
        snapshot.Run();
        Assert.True(snapshot.Task.IsFaulted);
        Assert.Equal(0, UsedKeyGroups);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestReleasedAfterCancellation(bool isSavepoint)
    {
        // before it runs
        IRunnableFuture<SnapshotResult<IKeyedStateHandle>> snapshot =
            StartSnapshot(isSavepoint, new MemCheckpointStreamFactory(100_000));
        Assert.True(snapshot.Cancel());
        Assert.Equal(0, UsedKeyGroups);

        // while it runs
        using var reached = new ManualResetEventSlim();
        using var continueWriting = new ManualResetEventSlim();
        var streamFactory = new BlockingStreamFactory(10) { Reached = reached, Continue = continueWriting };
        snapshot = StartSnapshot(isSavepoint, streamFactory);
        TestThread runner = TestThread.Start(snapshot.Run);
        reached.Wait();
        Assert.True(snapshot.Cancel());
        runner.Sync();
        Assert.True(snapshot.Task.IsCanceled);
        Assert.Equal(0, UsedKeyGroups);
    }

    /// <summary>Another snapshot uses its own state.</summary>
    [Fact]
    public void TestReleaseOnlyOwnState()
    {
        HeapSnapshotResources<int> first = _strategy.SyncPrepareResources(1);
        HeapSnapshotResources<int> second = _strategy.SyncPrepareResources(2);
        first.Release();
        Assert.Equal(10, UsedKeyGroups);
        second.Release();
        Assert.Equal(0, UsedKeyGroups);
    }

    [Fact]
    public void TestTooManyStates()
    {
        var tables = new StateTable<int>[short.MaxValue + 1];
        var exception = Assert.Throws<InvalidOperationException>(
            () => new HeapSnapshotResources<int>(
                tables, [], KeyGroupRange.Of(0, 0), IntSerializer.Instance, 1));
        Assert.Equal(
            "Too many states: 32768. Currently at most 32767 states are supported", exception.Message);
    }

    /// <summary>A savepoint stops between two key groups, even if its stream can still be written after it
    /// was closed.</summary>
    [Fact]
    public void TestSavepointStopsWhenCancelled()
    {
        HeapSnapshotResources<int> resources = _strategy.SyncPrepareResources(1);
        var snapshotRegistry = new CloseableRegistry();
        long closedAt = 0;
        long end = 0;
        SnapshotResult<IKeyedStateHandle> Write(int writesUntilClose)
        {
            var stream = new LenientStream(position =>
            {
                end = position;
                if (--writesUntilClose == 0)
                {
                    closedAt = position;
                    snapshotRegistry.Dispose();
                }
            });
            return new FullSnapshotAsyncWriter<int>(
                SavepointType.Savepoint(FlinkNet.Core.Execution.SavepointFormatType.Canonical),
                () => stream,
                resources).Get(snapshotRegistry);
        }

        Write(int.MaxValue);
        long size = end;
        var exception = Assert.Throws<OperationCanceledException>(() => Write(200));
        Assert.Equal("The snapshot was cancelled.", exception.Message);

        // about one of ten key groups
        Assert.InRange(closedAt, 1, size / 2);
        Assert.InRange(end - closedAt, 0, size / 4);
    }

    /// <summary>A snapshot that is cancelled right after its last byte does not complete either.</summary>
    [Fact]
    public void TestCancelledAtTheEnd()
    {
        CheckpointOptions options = CheckpointOptions.ForCheckpointWithDefaultLocation();
        CheckEnd(
            streamFactory => _strategy.AsyncSnapshot(
                _strategy.SyncPrepareResources(1), 1, 1, streamFactory, options),
            "Stream already unregistered.");
        CheckEnd(
            streamFactory => new SavepointSnapshotStrategy<int>(_strategy.SyncPrepareResources(1))
                .AsyncSnapshot(_strategy.SyncPrepareResources(1), 1, 1, streamFactory, options),
            "Stream is already unregistered/closed.");

        var listState = new PartitionableListState<int>(new RegisteredOperatorStateBackendMetaInfo<int>(
            "test", IntSerializer.Instance, OperatorStateMode.SplitDistribute));
        listState.Add(1);
        var operatorStrategy = new DefaultOperatorStateBackendSnapshotStrategy(
            new Dictionary<string, PartitionableListState> { ["test"] = listState },
            new Dictionary<string, HeapBroadcastState>());
        CheckEnd(
            streamFactory => operatorStrategy.AsyncSnapshot(
                operatorStrategy.SyncPrepareResources(1), 1, 1, streamFactory, options),
            "Stream was already unregistered.");
    }

    private static void CheckEnd<T>(
        Func<ICheckpointStreamFactory, SnapshotResultSupplier<T>> startSnapshot, string expectedMessage)
        where T : class, IStateObject
    {
        long size = 0;
        var registry = new CloseableRegistry();
        Assert.NotNull(
            startSnapshot(new LenientStreamFactory(position => size = position))(registry)
                .JobManagerOwnedSnapshot);
        Assert.Equal(0, registry.NumberOfRegisteredCloseables);

        var streamFactory = new LenientStreamFactory(position =>
        {
            if (position == size)
            {
                registry.Dispose();
            }
        });
        SnapshotResultSupplier<T> snapshot = startSnapshot(streamFactory);
        var exception = Assert.Throws<IOException>(() => snapshot(registry));
        Assert.Equal(expectedMessage, exception.Message);
    }

    private sealed class FailingStreamFactory() : LenientStreamFactory(position =>
    {
        if (position > 500)
        {
            throw new IOException("expected");
        }
    });

    private class LenientStreamFactory(Action<long> onWrite) : ICheckpointStreamFactory
    {
        public CheckpointStateOutputStream CreateCheckpointStateOutputStream(CheckpointedStateScope scope) =>
            new LenientStream(onWrite);
    }

    /// <summary>A stream that does not notice when it is closed.</summary>
    private sealed class LenientStream(Action<long> onWrite) : CheckpointStateOutputStream
    {
        private long _position;

        public override void Write(ReadOnlySpan<byte> buffer)
        {
            _position += buffer.Length;
            onWrite(_position);
        }

        public override void WriteByte(byte value) => Write([value]);

        public override long GetPos() => _position;

        public override void Flush()
        {
        }

        public override void Sync()
        {
        }

        public override IStreamStateHandle CloseAndGetHandle() => new ByteStreamStateHandle("test", []);
    }
}
