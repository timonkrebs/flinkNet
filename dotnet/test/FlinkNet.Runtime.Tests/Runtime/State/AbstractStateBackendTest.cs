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
using FlinkNet.Core.Fs;
using FlinkNet.Metrics.Groups;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Ttl;
using FlinkNet.Tests.TestUtils;

namespace FlinkNet.Tests.Runtime.State;

/// <summary>Creates state backends for tests, takes snapshots of them and restores these.</summary>
public abstract class AbstractStateBackendTest : IDisposable
{
    private readonly CloseableRegistry _savepointRegistry = new();

    // lazily initialized stream storage
    private ICheckpointStreamFactory? _streamFactory;
    private long _checkpointId;

    public void Dispose()
    {
        Temp.Dispose();
        GC.SuppressFinalize(this);
    }

    protected TemporaryFolder Temp { get; } = new();

    protected ExecutionConfig ExecutionConfig { get; set; } = new();

    /// <summary>The time for state that expires.</summary>
    protected ITtlTimeProvider TimeProvider { get; set; } = TtlTimeProvider.Default;

    protected abstract IStateBackend GetStateBackend();

    protected abstract ICheckpointStorage GetCheckpointStorage();

    /// <summary>Whether to save the state per key in the format that is the same for all state backends, as
    /// for a savepoint. Not in Java, which has such tests only together with whole jobs.</summary>
    protected virtual bool UseSavepoints => false;

    protected ICheckpointStreamFactory StreamFactory => _streamFactory ??= GetCheckpointStorage()
        .CreateCheckpointStorage(new JobID())
        .ResolveCheckpointStorageLocation(1, CheckpointStorageLocationReference.Default);

    // ------------------------------------------------------------------------
    //  state per key
    // ------------------------------------------------------------------------

    /// <summary>Creates a backend for ten key groups, and restores the state if there is any.</summary>
    protected ICheckpointableKeyedStateBackend<TKey> CreateKeyedBackend<TKey>(
        TypeSerializer<TKey> keySerializer, params IKeyedStateHandle?[] state) =>
        CreateKeyedBackend(keySerializer, 10, new KeyGroupRange(0, 9), state);

    protected ICheckpointableKeyedStateBackend<TKey> CreateKeyedBackend<TKey>(
        TypeSerializer<TKey> keySerializer,
        int numberOfKeyGroups,
        KeyGroupRange keyGroupRange,
        params IKeyedStateHandle?[] state) =>
        CreateKeyedBackend(keySerializer, numberOfKeyGroups, keyGroupRange, new CloseableRegistry(), state);

    /// <summary>Creates a backend whose restore can be stopped by closing the registry.</summary>
    protected ICheckpointableKeyedStateBackend<TKey> CreateKeyedBackend<TKey>(
        TypeSerializer<TKey> keySerializer,
        int numberOfKeyGroups,
        KeyGroupRange keyGroupRange,
        CloseableRegistry cancelStreamRegistry,
        params IKeyedStateHandle?[] state) =>
        GetStateBackend().CreateKeyedStateBackend(
            new KeyedStateBackendParameters<TKey>(
                ExecutionConfig,
                new JobID(),
                "test_op",
                keySerializer,
                numberOfKeyGroups,
                keyGroupRange,
                TimeProvider,
                new UnregisteredMetricsGroup(),
                [.. state.OfType<IKeyedStateHandle>()],
                cancelStreamRegistry));

    /// <summary>Returns the state without a namespace.</summary>
    protected static TState GetState<TKey, TState, TValue>(
        IKeyedStateBackend<TKey> backend, StateDescriptor<TState, TValue> descriptor)
        where TState : IState =>
        backend.GetPartitionedState(VoidNamespace.Instance, VoidNamespaceSerializer.Instance, descriptor);

    /// <summary>Returns the number of keys with state, over all states.</summary>
    protected static int NumEntries<TKey>(IKeyedStateBackend<TKey> backend) =>
        ((ITestableKeyedStateBackend<TKey>)backend).NumKeyValueStateEntries();

    /// <summary>Starts a snapshot, which has to be run afterwards.</summary>
    protected IRunnableFuture<SnapshotResult<IKeyedStateHandle>> StartSnapshot<TKey>(
        ICheckpointableKeyedStateBackend<TKey> backend, ICheckpointStreamFactory streamFactory)
    {
        var options = CheckpointOptions.ForCheckpointWithDefaultLocation();
        if (!UseSavepoints)
        {
            return backend.Snapshot(_checkpointId++, 0, streamFactory, options);
        }

        SavepointResources<TKey> resources = backend.Savepoint();
        return new SnapshotStrategyRunner<IKeyedStateHandle, IFullSnapshotResources<TKey>>(
                "Asynchronous full Savepoint",
                new SavepointSnapshotStrategy<TKey>(resources.SnapshotResources),
                _savepointRegistry,
                resources.PreferredSnapshotExecutionType)
            .Snapshot(_checkpointId++, 0, streamFactory, options);
    }

    /// <summary>Takes a snapshot.</summary>
    protected IKeyedStateHandle? RunSnapshot<TKey>(ICheckpointableKeyedStateBackend<TKey> backend) =>
        FutureUtils.RunIfNotDoneAndGet(StartSnapshot(backend, StreamFactory))!.JobManagerOwnedSnapshot;

    /// <summary>Closes a backend, and stops its snapshots.</summary>
    protected void Close<TKey>(ICheckpointableKeyedStateBackend<TKey> backend)
    {
        backend.Close();
        _savepointRegistry.Dispose();
    }

    // ------------------------------------------------------------------------
    //  state of an operator
    // ------------------------------------------------------------------------

    /// <summary>Creates a backend, and restores the state if there is any.</summary>
    protected IOperatorStateBackend CreateOperatorStateBackend(params IOperatorStateHandle?[] state) =>
        CreateOperatorStateBackend(new CloseableRegistry(), state);

    /// <summary>Creates a backend whose restore can be stopped by closing the registry.</summary>
    protected IOperatorStateBackend CreateOperatorStateBackend(
        CloseableRegistry cancelStreamRegistry, params IOperatorStateHandle?[] state) =>
        GetStateBackend().CreateOperatorStateBackend(
            new OperatorStateBackendParameters(
                ExecutionConfig,
                "test_op",
                [.. state.OfType<IOperatorStateHandle>()],
                cancelStreamRegistry));

    /// <summary>Takes a snapshot.</summary>
    protected IOperatorStateHandle? RunSnapshot(IOperatorStateBackend backend) =>
        FutureUtils.RunIfNotDoneAndGet(
                backend.Snapshot(
                    _checkpointId++, 0, StreamFactory, CheckpointOptions.ForCheckpointWithDefaultLocation()))!
            .JobManagerOwnedSnapshot;
}
