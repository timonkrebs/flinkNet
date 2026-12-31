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
using FlinkNet.Metrics.Groups;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Hashmap;
using FlinkNet.Runtime.State.Ttl;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Tests.Runtime.Checkpoint;
using FlinkNet.Tests.Streaming.Runtime.Tasks;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Test for <see cref="StreamTaskStateInitializerImpl"/>.</summary>
public class StreamTaskStateInitializerImplTest
{
    private static readonly OperatorID OperatorID = new(47, 11);

    private readonly CloseableRegistry _closeableRegistry = new();

    private readonly SubTaskInitializationMetricsBuilder _metricsBuilder = new(0);

    private IStreamOperatorStateContext CreateContext(
        OperatorSubtaskState? restoredState,
        TypeSerializer? keySerializer,
        bool isUsingCustomRawKeyedState = false,
        IStateBackend? stateBackend = null,
        TaskStateSnapshot? localState = null)
    {
        JobManagerTaskRestore? restore = restoredState is null
            ? null
            : new JobManagerTaskRestore(
                42,
                new TaskStateSnapshot(
                    new Dictionary<OperatorID, OperatorSubtaskState> { [OperatorID] = restoredState }));
        return new StreamTaskStateInitializerImpl(
                new TestEnvironment { TaskStateManager = new TestTaskStateManager(restore, localState) },
                stateBackend ?? new HashMapStateBackend(),
                _metricsBuilder,
                TtlTimeProvider.Default,
                InternalTimeServiceManagerImpl.Provider,
                IStreamTaskCancellationContext.AlwaysRunning())
            .StreamOperatorStateContext(
                OperatorID,
                "TestOperator",
                new TestProcessingTimeService(),
                keySerializer,
                _closeableRegistry,
                new UnregisteredMetricsGroup(),
                1.0,
                isUsingCustomRawKeyedState);
    }

    private void CheckCloseablesRegistered(IStreamOperatorStateContext context)
    {
        Assert.True(_closeableRegistry.UnregisterBackend(context.OperatorStateBackend));
        Assert.True(_closeableRegistry.UnregisterBackend(context.KeyedStateBackend));
        Assert.True(_closeableRegistry.UnregisterCloseable(context.RawKeyedStateInputs));
        Assert.True(_closeableRegistry.UnregisterCloseable(context.RawOperatorStateInputs));
        Assert.Equal(0, _closeableRegistry.NumberOfRegisteredCloseables);
    }

    private static KeyGroupsStateHandle RawKeyedState(params byte[] data)
    {
        var offsets = new KeyGroupRangeOffsets(0, 0);
        offsets.SetKeyGroupOffset(0, 0);
        return new KeyGroupsStateHandle(offsets, new CountingStateHandle(data));
    }

    private static OperatorStreamStateHandle RawOperatorState(params long[] offsets) => new(
        new Dictionary<string, OperatorStateMetaInfo>
        {
            [DefaultOperatorStateBackend.DefaultOperatorStateName] =
                new(offsets, OperatorStateMode.SplitDistribute),
        },
        new CountingStateHandle(new byte[36]));

    /// <summary>Saves the state of an operator with one value per key and a list.</summary>
    private static OperatorSubtaskState CreateManagedState()
    {
        var registry = new CloseableRegistry();
        IStreamOperatorStateContext context = new StreamTaskStateInitializerImplTest().CreateContext(
            restoredState: null, IntSerializer.Instance);
        using var handler = new StreamOperatorStateHandler(context, new ExecutionConfig(), registry);
        handler.SetCurrentKey(1);
        handler.KeyedStateStore!.GetState(new ValueStateDescriptor<long>("value", LongSerializer.Instance))
            .Update(2);
        handler.OperatorStateBackend.GetListState(new ListStateDescriptor<int>("list")).Add(3);
        return OperatorSnapshotFinalizer.Create(handler.SnapshotState(
            new EmptyOperator(),
            context.InternalTimerServiceManager,
            "operator",
            42,
            0,
            CheckpointOptions.ForCheckpointWithDefaultLocation(),
            new RecordingStreamFactory(),
            isUsingCustomRawKeyedState: false)).JobManagerOwnedState;
    }

    [Fact]
    public void TestNoRestore()
    {
        IStreamOperatorStateContext stateContext = CreateContext(restoredState: null, IntSerializer.Instance);

        Assert.False(stateContext.IsRestored);
        Assert.NotNull(stateContext.OperatorStateBackend);
        Assert.IsAssignableFrom<ICheckpointableKeyedStateBackend<int>>(stateContext.KeyedStateBackend);
        Assert.IsAssignableFrom<IInternalTimeServiceManager<int>>(stateContext.InternalTimerServiceManager);
        Assert.Same(IntSerializer.Instance, stateContext.KeySerializer);
        Assert.Empty(stateContext.RawKeyedStateInputs);
        Assert.Empty(stateContext.RawOperatorStateInputs);
        CheckCloseablesRegistered(stateContext);
    }

    [Fact]
    public void TestWithRestore()
    {
        OperatorSubtaskState operatorSubtaskState = CreateManagedState() with
        {
            RawOperatorState =
                StateObjectCollection.Singleton<IOperatorStateHandle>(RawOperatorState(0, 20, 30)),
            RawKeyedState = StateObjectCollection.Singleton<IKeyedStateHandle>(RawKeyedState(1, 2, 3)),
        };

        IStreamOperatorStateContext stateContext = CreateContext(
            operatorSubtaskState, IntSerializer.Instance, isUsingCustomRawKeyedState: true);

        Assert.True(stateContext.IsRestored);
        Assert.Equal(42, stateContext.RestoredCheckpointId);
        Assert.Equal(["list"], stateContext.OperatorStateBackend.GetRegisteredStateNames());
        stateContext.KeyedStateBackend!.SetUntypedCurrentKey(1);
        Assert.Equal(
            2,
            stateContext.KeyedStateBackend.GetPartitionedState(
                VoidNamespace.Instance,
                VoidNamespaceSerializer.Instance,
                new ValueStateDescriptor<long>("value", LongSerializer.Instance)).Value());
        Assert.Single(stateContext.RawKeyedStateInputs);
        Assert.Equal(3, stateContext.RawOperatorStateInputs.Count());

        Assert.Equal(
            new Dictionary<string, long> { ["RestoredStateSizeBytes.LOCAL_MEMORY"] =
                operatorSubtaskState.StateSize },
            _metricsBuilder.Build(1).DurationMetrics);
        CheckCloseablesRegistered(stateContext);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestOperatorWithoutKeys()
    {
        IStreamOperatorStateContext stateContext = CreateContext(CreateManagedState(), keySerializer: null);

        Assert.True(stateContext.IsRestored);
        Assert.Null(stateContext.KeyedStateBackend);
        Assert.Null(stateContext.InternalTimerServiceManager);
        Assert.Null(stateContext.KeySerializer);
        Assert.Empty(stateContext.RawKeyedStateInputs);
        Assert.Equal(["list"], stateContext.OperatorStateBackend.GetRegisteredStateNames());
        Assert.Equal(3, _closeableRegistry.NumberOfRegisteredCloseables);
    }

    /// <summary>Not in Java. Raw keyed state contains timers, unless the operator uses it.</summary>
    [Fact]
    public void TestTimersReadRawKeyedState()
    {
        OperatorSubtaskState noTimers = new()
        {
            RawKeyedState = StateObjectCollection.Singleton<IKeyedStateHandle>(RawKeyedState(1, 2, 3)),
        };

        CreateContext(noTimers, IntSerializer.Instance, isUsingCustomRawKeyedState: true);
        Assert.Throws<FlinkException>(() => CreateContext(noTimers, IntSerializer.Instance));
    }

    /// <summary>Not in Java. Everything that was created is released if a later part fails.</summary>
    [Fact]
    public void TestReleasesEverythingAfterFailure()
    {
        var stateBackend = new RecordingStateBackend();
        OperatorSubtaskState wrongRawState = CreateManagedState() with
        {
            RawKeyedState = StateObjectCollection.Singleton(
                StateHandleDummyUtil.CreateKeyedStateHandleFromSeed(0)),
        };

        var exception = Assert.Throws<FlinkException>(
            () => CreateContext(wrongRawState, IntSerializer.Instance, stateBackend: stateBackend));

        Assert.Equal("Exception while creating StreamOperatorStateContext.", exception.Message);
        Assert.IsType<InvalidOperationException>(exception.InnerException);
        Assert.Equal(0, _closeableRegistry.NumberOfRegisteredCloseables);
        Assert.Empty(stateBackend.OperatorStateBackend!.GetRegisteredStateNames());
        Assert.Equal(
            0, ((AbstractKeyedStateBackend<int>)stateBackend.KeyedStateBackend!).NumKeyValueStatesByName);
    }

    /// <summary>Not in Java. Raw state has no local copies yet.</summary>
    [Fact]
    public void TestLocalRawStateIsNotSupported()
    {
        IKeyedStateHandle remote = RawKeyedState(1, 2, 3);
        IKeyedStateHandle local = RawKeyedState(1, 2, 3);
        var localState = new TaskStateSnapshot(new Dictionary<OperatorID, OperatorSubtaskState>
        {
            [OperatorID] = new() { RawKeyedState = StateObjectCollection.Singleton(local) },
        });

        var exception = Assert.Throws<FlinkException>(() => CreateContext(
            new OperatorSubtaskState { RawKeyedState = StateObjectCollection.Singleton(remote) },
            IntSerializer.Instance,
            localState: localState));

        Assert.StartsWith(
            "Local recovery is currently not implemented for raw keyed state",
            exception.InnerException!.Message);
    }

    /// <summary>Not in Java. If the local copy is broken, the state comes from the checkpoint.</summary>
    [Fact]
    public void TestFallsBackToRemoteState()
    {
        OperatorSubtaskState remoteState = CreateManagedState();
        IOperatorStateHandle remote = remoteState.ManagedOperatorState.Single();
        var brokenCopy = new CountingStateHandle(1, 2, 3);
        var localState = new TaskStateSnapshot(new Dictionary<OperatorID, OperatorSubtaskState>
        {
            [OperatorID] = new()
            {
                ManagedOperatorState = StateObjectCollection.Singleton<IOperatorStateHandle>(
                    new OperatorStreamStateHandle(remote.StateNameToPartitionOffsets, brokenCopy)),
            },
        });

        IStreamOperatorStateContext context =
            CreateContext(remoteState, IntSerializer.Instance, localState: localState);

        Assert.Equal(1, brokenCopy.Opened);
        Assert.Equal(["list"], context.OperatorStateBackend.GetRegisteredStateNames());
        CheckCloseablesRegistered(context);
    }

    private sealed class EmptyOperator : ICheckpointedStreamOperator
    {
        public void InitializeState(IStateInitializationContext context)
        {
        }

        public void SnapshotState(IStateSnapshotContext context)
        {
        }
    }

    /// <summary>Remembers the backends that it has created.</summary>
    private sealed class RecordingStateBackend : IStateBackend
    {
        private readonly HashMapStateBackend _stateBackend = new();

        public IOperatorStateBackend? OperatorStateBackend { get; private set; }

        public IKeyedStateBackend? KeyedStateBackend { get; private set; }

        public ICheckpointableKeyedStateBackend<TKey> CreateKeyedStateBackend<TKey>(
            KeyedStateBackendParameters<TKey> parameters)
        {
            ICheckpointableKeyedStateBackend<TKey> backend =
                _stateBackend.CreateKeyedStateBackend(parameters);
            KeyedStateBackend = backend;
            return backend;
        }

        public IOperatorStateBackend CreateOperatorStateBackend(OperatorStateBackendParameters parameters) =>
            OperatorStateBackend = _stateBackend.CreateOperatorStateBackend(parameters);
    }
}
