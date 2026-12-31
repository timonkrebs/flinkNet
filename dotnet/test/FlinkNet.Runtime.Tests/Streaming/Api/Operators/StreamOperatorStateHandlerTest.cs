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
using FlinkNet.Core.Execution;
using FlinkNet.Core.Fs;
using FlinkNet.Metrics.Groups;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Hashmap;
using FlinkNet.Runtime.State.Memory;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Tests.Streaming.Runtime.Tasks;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Tests for <see cref="StreamOperatorStateHandler"/>.</summary>
public sealed class StreamOperatorStateHandlerTest : IDisposable
{
    private static readonly OperatorID OperatorID = new(47, 11);

    private static readonly ValueStateDescriptor<long> KeyedState =
        new("keyedStateField", LongSerializer.Instance);

    private static readonly ListStateDescriptor<long> OperatorState =
        new("operatorStateField", LongSerializer.Instance);

    private readonly CloseableRegistry _closeableRegistry = new();

    private readonly RecordingStreamFactory _streamFactory = new();

    public void Dispose() => _closeableRegistry.Dispose();

    private IStreamOperatorStateContext CreateContext(
        TypeSerializer? keySerializer,
        OperatorSubtaskState? restoredState = null,
        IStateBackend? stateBackend = null)
    {
        JobManagerTaskRestore? restore = restoredState is null
            ? null
            : new JobManagerTaskRestore(
                41,
                new TaskStateSnapshot(
                    new Dictionary<OperatorID, OperatorSubtaskState> { [OperatorID] = restoredState }));
        return new StreamTaskStateInitializerImpl(
                new TestEnvironment { TaskStateManager = new TestTaskStateManager(restore) },
                stateBackend ?? new HashMapStateBackend())
            .StreamOperatorStateContext(
                OperatorID,
                "whatever",
                new TestProcessingTimeService(),
                keySerializer,
                _closeableRegistry,
                new UnregisteredMetricsGroup(),
                1.0,
                isUsingCustomRawKeyedState: true);
    }

    private StreamOperatorStateHandler CreateHandler(IStreamOperatorStateContext context) =>
        new(context, new ExecutionConfig(), _closeableRegistry);

    private OperatorSnapshotFutures TakeSnapshot(
        StreamOperatorStateHandler handler,
        ICheckpointedStreamOperator streamOperator,
        CheckpointOptions? options = null) =>
        handler.SnapshotState(
            streamOperator,
            timeServiceManager: null,
            "name",
            42,
            1,
            options ?? CheckpointOptions.ForCheckpointWithDefaultLocation(),
            _streamFactory,
            isUsingCustomRawKeyedState: true);

    /// <summary>Tests that a failing snapshot method call to the keyed state backend will trigger the closing
    /// of the StateSnapshotContextSynchronousImpl and the cancellation of the OperatorSnapshotResult. The
    /// latter is supposed to also cancel all assigned futures.</summary>
    [Fact]
    public void TestFailingBackendSnapshotMethod()
    {
        static FutureTask<SnapshotResult<T>> NewFuture<T>()
            where T : class, IStateObject => new(() => throw new NotSupportedException());

        var operatorSnapshotResult = new OperatorSnapshotFutures
        {
            KeyedStateManagedFuture = NewFuture<IKeyedStateHandle>(),
            KeyedStateRawFuture = NewFuture<IKeyedStateHandle>(),
            OperatorStateManagedFuture = NewFuture<IOperatorStateHandle>(),
            OperatorStateRawFuture = NewFuture<IOperatorStateHandle>(),
        };

        var context = new StateSnapshotContextSynchronousImpl(
            42, 1, _streamFactory, new KeyGroupRange(0, 2), _closeableRegistry);
        context.GetRawKeyedOperatorStateOutput();
        context.GetRawOperatorStateOutput();
        IRunnableFuture<SnapshotResult<IKeyedStateHandle>> keyedStreamFuture =
            context.GetKeyedStateStreamFuture();
        IRunnableFuture<SnapshotResult<IOperatorStateHandle>> operatorStreamFuture =
            context.GetOperatorStateStreamFuture();

        IStreamOperatorStateContext stateContext = CreateContext(IntSerializer.Instance);
        StreamOperatorStateHandler stateHandler = CreateHandler(stateContext);
        var checkpointedStreamOperator = new TestOperator
        {
            OnInitializeState = initialization =>
            {
                initialization.KeyedStateStore.GetState(KeyedState).Update(42);
                initialization.OperatorStateStore.GetListState(OperatorState).Add(42);
            },
            OnSnapshotState = _ => throw new IOException("expected"),
        };

        stateHandler.SetCurrentKey(44);
        stateHandler.InitializeOperatorState(checkpointedStreamOperator);

        var keyedStateBackend = (AbstractKeyedStateBackend<int>)stateContext.KeyedStateBackend!;
        Assert.NotEmpty(stateContext.OperatorStateBackend.GetRegisteredStateNames());
        Assert.Equal(1, keyedStateBackend.NumKeyValueStatesByName);

        var exception = Assert.Throws<CheckpointException>(() => stateHandler.SnapshotState(
            checkpointedStreamOperator,
            stateContext.InternalTimerServiceManager,
            "42",
            42,
            42,
            CheckpointOptions.ForCheckpointWithDefaultLocation(),
            _streamFactory,
            operatorSnapshotResult,
            context,
            isUsingCustomRawKeyedState: false));

        Assert.Equal(CheckpointFailureReason.CheckpointDeclined, exception.CheckpointFailureReason);
        Assert.Contains("Could not complete snapshot 42 for operator 42.", exception.Message);
        Assert.Contains("expected", exception.InnerException!.ToString());
        Assert.True(operatorSnapshotResult.KeyedStateManagedFuture.Task.IsCanceled);
        Assert.True(operatorSnapshotResult.KeyedStateRawFuture.Task.IsCanceled);
        Assert.True(keyedStreamFuture.Task.IsCanceled);
        Assert.True(operatorSnapshotResult.OperatorStateManagedFuture.Task.IsCanceled);
        Assert.True(operatorSnapshotResult.OperatorStateRawFuture.Task.IsCanceled);
        Assert.True(operatorStreamFuture.Task.IsCanceled);
        Assert.All(_streamFactory.Streams, stream => Assert.True(stream.IsDiscarded));

        stateHandler.Dispose();

        Assert.Empty(stateContext.OperatorStateBackend.GetRegisteredBroadcastStateNames());
        Assert.Empty(stateContext.OperatorStateBackend.GetRegisteredStateNames());
        Assert.Equal(0, keyedStateBackend.NumKeyValueStatesByName);
        Assert.Equal(0, _closeableRegistry.NumberOfRegisteredCloseables);
    }

    /// <summary>Not in Java. Writes all four kinds of state, and reads them back.</summary>
    [Theory]
    [InlineData(null)]
    [InlineData(SavepointFormatType.Native)]
    [InlineData(SavepointFormatType.Canonical)]
    public void TestSnapshotAndRestore(SavepointFormatType? savepointFormat)
    {
        CheckpointOptions options = savepointFormat is { } format
            ? CheckpointOptions.AlignedNoTimeout(
                SavepointType.Savepoint(format), CheckpointStorageLocationReference.Default)
            : CheckpointOptions.ForCheckpointWithDefaultLocation();
        OperatorSubtaskState savedState;
        using (StreamOperatorStateHandler handler = CreateHandler(CreateContext(IntSerializer.Instance)))
        {
            var streamOperator = new TestOperator
            {
                OnInitializeState = context =>
                {
                    Assert.False(context.IsRestored);
                    Assert.Empty(context.RawKeyedStateInputs);
                    Assert.Empty(context.RawOperatorStateInputs);
                    handler.SetCurrentKey(1);
                    context.KeyedStateStore.GetState(KeyedState).Update(11);
                    handler.SetCurrentKey(2);
                    context.KeyedStateStore.GetState(KeyedState).Update(22);
                    context.OperatorStateStore.GetListState(OperatorState).AddAll([3, 4, 5]);
                },
                OnSnapshotState = context =>
                {
                    Assert.Equal(42, context.CheckpointId);
                    Assert.Equal(1, context.CheckpointTimestamp);
                    context.GetRawKeyedOperatorStateOutput().StartNewKeyGroup(0);
                    context.GetRawKeyedOperatorStateOutput().WriteByte(6);
                    for (byte partition = 7; partition <= 8; partition++)
                    {
                        context.GetRawOperatorStateOutput().StartNewPartition();
                        context.GetRawOperatorStateOutput().WriteByte(partition);
                    }
                },
            };
            handler.InitializeOperatorState(streamOperator);

            OperatorSnapshotFutures futures = TakeSnapshot(handler, streamOperator, options);
            // changes after the synchronous part don't belong to the snapshot
            handler.KeyedStateStore!.GetState(KeyedState).Update(-1);
            handler.OperatorStateBackend.GetListState(OperatorState).Add(-1);
            savedState = OperatorSnapshotFinalizer.Create(futures).JobManagerOwnedState;
        }

        Assert.All(_streamFactory.Streams, stream => Assert.True(stream.IsCompleted));
        Assert.Equal(4, _streamFactory.Streams.Count);
        Assert.Equal(0, _closeableRegistry.NumberOfRegisteredCloseables);
        Assert.Equal(
            savepointFormat == SavepointFormatType.Canonical,
            Assert.Single(savedState.ManagedKeyedState) is KeyGroupsSavepointStateHandle);

        using StreamOperatorStateHandler restored =
            CreateHandler(CreateContext(IntSerializer.Instance, savedState));
        int calls = 0;
        restored.InitializeOperatorState(new TestOperator
        {
            OnInitializeState = context =>
            {
                calls++;
                Assert.True(context.IsRestored);
                Assert.Equal(41, context.RestoredCheckpointId);
                IValueState<long> keyedState = context.KeyedStateStore.GetState(KeyedState);
                restored.SetCurrentKey(1);
                Assert.Equal(11, keyedState.Value());
                restored.SetCurrentKey(2);
                Assert.Equal(22, keyedState.Value());
                restored.SetCurrentKey(3);
                Assert.Equal(0, keyedState.Value());
                Assert.Equal([3, 4, 5], context.OperatorStateStore.GetListState(OperatorState).Get());

                KeyGroupStatePartitionStreamProvider raw = Assert.Single(context.RawKeyedStateInputs);
                Assert.Equal(0, raw.KeyGroupId);
                Assert.Equal(6, raw.GetStream().ReadByte());
                Assert.Equal(
                    [7, 8], context.RawOperatorStateInputs.Select(input => input.GetStream().ReadByte()));
            },
        });
        Assert.Equal(1, calls);
    }

    /// <summary>Not in Java. An operator that has to write its timers itself can't write other keyed
    /// state.</summary>
    [Theory]
    [InlineData(true, true, "raw keyed state to write.")]
    [InlineData(true, false, null)]
    [InlineData(false, false, "keyedStateBackend should be available with timeServiceManager")]
    public void TestTimersInRawKeyedState(
        bool isKeyed, bool isUsingCustomRawKeyedState, string? expectedMessage)
    {
        using StreamOperatorStateHandler handler = CreateHandler(CreateContext(
            isKeyed ? IntSerializer.Instance : null,
            stateBackend: new RecordingStateBackend { RequiresLegacySynchronousTimerSnapshots = true }));
        var timeServiceManager = new TestTimeServiceManager();
        Func<OperatorSnapshotFutures> takeSnapshot = () => handler.SnapshotState(
            new TestOperator(),
            timeServiceManager,
            "name",
            42,
            1,
            CheckpointOptions.ForCheckpointWithDefaultLocation(),
            _streamFactory,
            isUsingCustomRawKeyedState);

        if (expectedMessage is null)
        {
            OperatorSubtaskState state =
                OperatorSnapshotFinalizer.Create(takeSnapshot()).JobManagerOwnedState;
            Assert.Equal(1, Assert.Single(state.RawKeyedState).StateSize);
            Assert.Equal("name", timeServiceManager.OperatorName);
        }
        else
        {
            var exception = Assert.Throws<CheckpointException>(takeSnapshot);
            Assert.EndsWith(expectedMessage, exception.InnerException!.Message);
            Assert.Null(timeServiceManager.OperatorName);
        }
    }

    /// <summary>Not in Java. The streams with the written state are only open while the operator is
    /// initialized, also if that fails.</summary>
    [Fact]
    public void TestClosesRawStateInputs()
    {
        var openedStreams = new List<ObservedInputStream>();
        ObservedStateHandle NewHandle(string name) =>
            new(new ByteStreamStateHandle(name, [1, 2]), onRead: () => { }, openedStreams.Add);
        var state = new OperatorSubtaskState
        {
            RawKeyedState = StateObjectCollection.Singleton<IKeyedStateHandle>(new KeyGroupsStateHandle(
                new KeyGroupRangeOffsets(new KeyGroupRange(0, 0), [0]), NewHandle("keyed"))),
            RawOperatorState = StateObjectCollection.Singleton<IOperatorStateHandle>(
                new OperatorStreamStateHandle(
                    new Dictionary<string, OperatorStateMetaInfo>
                    {
                        [DefaultOperatorStateBackend.DefaultOperatorStateName] =
                            new([0, 1], OperatorStateMode.SplitDistribute),
                    },
                    NewHandle("operator"))),
        };
        IStreamOperatorStateContext context = CreateContext(IntSerializer.Instance, state);
        using StreamOperatorStateHandler handler = CreateHandler(context);
        Assert.True(_closeableRegistry.IsCloseableRegistered(context.RawKeyedStateInputs));
        Assert.True(_closeableRegistry.IsCloseableRegistered(context.RawOperatorStateInputs));

        Assert.Throws<IOException>(() => handler.InitializeOperatorState(
            new TestOperator
            {
                OnInitializeState = initialization =>
                {
                    initialization.RawKeyedStateInputs.First().GetStream();
                    initialization.RawOperatorStateInputs.First().GetStream();
                    Assert.All(openedStreams, stream => Assert.Equal(0, stream.Closed));
                    throw new IOException("expected");
                },
            }));

        Assert.False(_closeableRegistry.IsCloseableRegistered(context.RawKeyedStateInputs));
        Assert.False(_closeableRegistry.IsCloseableRegistered(context.RawOperatorStateInputs));
        Assert.Equal(2, openedStreams.Count);
        Assert.All(openedStreams, stream => Assert.Equal(1, stream.Closed));
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestOperatorWithoutKeys()
    {
        using StreamOperatorStateHandler handler = CreateHandler(CreateContext(keySerializer: null));

        Assert.Null(handler.KeyedStateBackend);
        Assert.Null(handler.KeyedStateStore);
        Assert.Null(handler.KeySerializer);
        handler.SetCurrentKey("ignored");
        Assert.Throws<NotSupportedException>(() => handler.CurrentKey);
        Assert.Throws<InvalidOperationException>(() => handler.GetPartitionedState(
            VoidNamespace.Instance, VoidNamespaceSerializer.Instance, KeyedState));
        Assert.Throws<InvalidOperationException>(() => handler.GetOrCreateKeyedState(
            VoidNamespaceSerializer.Instance, KeyedState));
        handler.NotifyCheckpointComplete(1);
        handler.NotifyCheckpointAborted(2);

        handler.OperatorStateBackend.GetListState(OperatorState).Add(1);
        OperatorSubtaskState state =
            OperatorSnapshotFinalizer.Create(TakeSnapshot(handler, new TestOperator())).JobManagerOwnedState;
        Assert.Single(state.ManagedOperatorState);
        Assert.Empty(state.ManagedKeyedState);
        Assert.Empty(state.RawKeyedState);
        Assert.Empty(state.RawOperatorState);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestCurrentKey()
    {
        using StreamOperatorStateHandler handler = CreateHandler(CreateContext(IntSerializer.Instance));

        Assert.Null(handler.CurrentKey);
        handler.SetCurrentKey(5);
        Assert.Equal(5, handler.CurrentKey);
        Assert.Same(IntSerializer.Instance, handler.KeySerializer);
        IValueState<long> state = handler.GetPartitionedState(
            VoidNamespace.Instance, VoidNamespaceSerializer.Instance, KeyedState);
        state.Update(6);
        Assert.Equal(6, handler.KeyedStateStore!.GetState(KeyedState).Value());

        var exception = Assert.Throws<FlinkRuntimeException>(() => handler.SetCurrentKey("a"));
        Assert.Contains("setting the current key", exception.Message);

        using StreamOperatorStateHandler other = CreateHandler(CreateContext(StringSerializer.Instance));
        exception = Assert.Throws<FlinkRuntimeException>(() => other.SetCurrentKey<string>(null!));
        Assert.Contains("setting the current key", exception.Message);
    }

    /// <summary>Its timers only need one byte.</summary>
    private sealed class TestTimeServiceManager : IInternalTimeServiceManager
    {
        public string? OperatorName { get; private set; }

        public void AdvanceWatermark(Watermark watermark) => throw new NotSupportedException();

        public bool TryAdvanceWatermark(Watermark watermark, Func<bool> shouldStopAdvancing) =>
            throw new NotSupportedException();

        public void SnapshotToRawKeyedState(
            KeyedStateCheckpointOutputStream stateCheckpointOutputStream, string operatorName)
        {
            OperatorName = operatorName;
            stateCheckpointOutputStream.StartNewKeyGroup(0);
            stateCheckpointOutputStream.WriteByte(1);
        }
    }

    private sealed class TestOperator : ICheckpointedStreamOperator
    {
        public Action<IStateInitializationContext>? OnInitializeState { get; init; }

        public Action<IStateSnapshotContext>? OnSnapshotState { get; init; }

        public void InitializeState(IStateInitializationContext context) =>
            OnInitializeState?.Invoke(context);

        public void SnapshotState(IStateSnapshotContext context) => OnSnapshotState?.Invoke(context);
    }
}
