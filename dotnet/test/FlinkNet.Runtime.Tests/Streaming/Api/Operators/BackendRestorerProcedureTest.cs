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
using FlinkNet.Core.Fs;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Memory;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Tests for <see cref="BackendRestorerProcedure{TBackend, TState}"/>.</summary>
public class BackendRestorerProcedureTest
{
    private readonly CloseableRegistry _closeableRegistry = new();

    private BackendRestorerProcedure<IOperatorStateBackend, IOperatorStateHandle> CreateRestorer() =>
        new(CreateBackend, _closeableRegistry, "test op state backend");

    private static IOperatorStateBackend CreateBackend(
        IReadOnlyCollection<IOperatorStateHandle> stateHandles) =>
        new DefaultOperatorStateBackendBuilder(
            new ExecutionConfig(), true, stateHandles, new CloseableRegistry()).Build();

    private static CountingStateHandle NewFailingHandle() =>
        new(1, 2) { OnOpen = () => throw new IOException("expected") };

    private static IReadOnlyList<StateObjectCollection<IOperatorStateHandle>> RestoreOptions(
        params IStreamStateHandle[] handles) =>
        handles
            .Select(handle => StateObjectCollection.Singleton<IOperatorStateHandle>(
                new OperatorStreamStateHandle(new Dictionary<string, OperatorStateMetaInfo>(), handle)))
            .ToArray();

    /// <summary>Tests that the restore procedure follows the order of the iterator and will retries failed
    /// attempts if there are more options.</summary>
    [Fact]
    public async Task TestRestoreProcedureOrderAndFailure()
    {
        var stateDescriptor = new ListStateDescriptor<int>("test-state");
        SnapshotResult<IOperatorStateHandle> snapshotResult;
        using (IOperatorStateBackend originalBackend = CreateBackend([]))
        {
            originalBackend.GetListState(stateDescriptor).AddAll([0, 1, 2, 3]);
            var snapshot = originalBackend.Snapshot(
                0,
                0,
                new MemCheckpointStreamFactory(1024),
                CheckpointOptions.ForCheckpointWithDefaultLocation());
            snapshot.Run();
            snapshotResult = await snapshot.Task;
        }

        CountingStateHandle firstFailHandle = NewFailingHandle();
        CountingStateHandle thirdNotUsedHandle = NewFailingHandle();
        IOperatorStateHandle secondSuccessHandle = snapshotResult.JobManagerOwnedSnapshot!;
        var stats = new StateObjectSizeStatsCollector();

        using IOperatorStateBackend restoredBackend = CreateRestorer().CreateAndRestore(
            [
                RestoreOptions(firstFailHandle)[0],
                StateObjectCollection.Singleton(secondSuccessHandle),
                RestoreOptions(thirdNotUsedHandle)[0],
            ],
            stats);

        Assert.Equal(1, firstFailHandle.Opened);
        Assert.Equal(0, thirdNotUsedHandle.Opened);
        Assert.Equal([0, 1, 2, 3], restoredBackend.GetListState(stateDescriptor).Get());
        Assert.True(_closeableRegistry.UnregisterBackend(restoredBackend));
        // only counts the alternative that was used
        Assert.Equal(secondSuccessHandle.StateSize, Assert.Single(stats.Stats).Value);
    }

    /// <summary>Tests if there is an exception if all restore attempts are exhausted and failed.</summary>
    [Fact]
    public void TestExceptionThrownIfAllRestoresFailed()
    {
        CountingStateHandle[] handles = [NewFailingHandle(), NewFailingHandle(), NewFailingHandle()];

        var exception = Assert.Throws<FlinkException>(() =>
            CreateRestorer().CreateAndRestore(RestoreOptions(handles), new StateObjectSizeStatsCollector()));

        Assert.All(handles, handle => Assert.Equal(1, handle.Opened));
        Assert.Equal(
            "Could not restore test op state backend from any of the 3 provided restore options.",
            exception.Message);
        Assert.Equal(3, Assert.IsType<AggregateException>(exception.InnerException).InnerExceptions.Count);
        Assert.Equal(0, _closeableRegistry.NumberOfRegisteredCloseables);
    }

    /// <summary>Test that the restore can be stopped via the provided closeable registry.</summary>
    [Fact]
    public async Task TestCanBeCanceledViaRegistry()
    {
        using var waitForBlock = new ManualResetEventSlim();
        using var unblock = new ManualResetEventSlim();
        var blockingRestoreHandle = new ObservedStateHandle(
            new ByteStreamStateHandle("blocking", []),
            onRead: () =>
            {
                waitForBlock.Set();
                unblock.WaitOrTimeout();
            },
            onOpen: _ => { });
        CountingStateHandle notUsedHandle = NewFailingHandle();

        Task<IOperatorStateBackend> restore = Task.Run(() => CreateRestorer().CreateAndRestore(
            RestoreOptions(blockingRestoreHandle, notUsedHandle), new StateObjectSizeStatsCollector()));
        waitForBlock.WaitOrTimeout();
        _closeableRegistry.Dispose();
        unblock.Set();

        FlinkException exception = await Assert.ThrowsAsync<FlinkException>(() => restore.OrTimeout());
        Assert.Equal("Stopping restore attempts for already cancelled task.", exception.Message);
        Assert.Equal(0, notUsedHandle.Opened);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestWithoutRestoreOptions()
    {
        using IOperatorStateBackend backend =
            CreateRestorer().CreateAndRestore([], new StateObjectSizeStatsCollector());

        Assert.Empty(backend.GetRegisteredStateNames());
        Assert.True(_closeableRegistry.UnregisterBackend(backend));
    }

    /// <summary>Not in Java. A backend is released if the task was cancelled while it was created.</summary>
    [Fact]
    public void TestReleasesBackendIfCancelled()
    {
        IOperatorStateBackend? created = null;
        var restorer = new BackendRestorerProcedure<IOperatorStateBackend, IOperatorStateHandle>(
            stateHandles =>
            {
                created = CreateBackend(stateHandles);
                created.GetListState(new ListStateDescriptor<int>("test-state"));
                _closeableRegistry.Dispose();
                return created;
            },
            _closeableRegistry,
            "backend");

        var exception = Assert.Throws<FlinkException>(
            () => restorer.CreateAndRestore([], new StateObjectSizeStatsCollector()));

        Assert.IsType<IOException>(exception.InnerException);
        Assert.Empty(created!.GetRegisteredStateNames());
    }
}
