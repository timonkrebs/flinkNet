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

using System.Collections.Concurrent;
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Hashmap;
using FlinkNet.Runtime.State.Storage;
using FlinkNet.Streaming.Api.Graph;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Tests.Runtime.State.Ttl;
using FlinkNet.Tests.Streaming.Runtime.Tasks;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util;
using IProcessingTimeService = FlinkNet.Streaming.Runtime.Tasks.IProcessingTimeService;

namespace FlinkNet.Tests.Streaming.Util;

/// <summary>Base class for <see cref="AbstractStreamOperator{TOut}"/> test harnesses.</summary>
/// <typeparam name="TOut">The type of the elements that the operator emits.</typeparam>
public class AbstractStreamOperatorTestHarness<TOut> : IDisposable
{
    private readonly Dictionary<OutputTag, ConcurrentQueue<object>> _sideOutputLists = [];

    private readonly MockTtlTimeProvider _ttlTimeProvider = new();

    private readonly MockStreamTask _mockTask;

    private readonly TimerCountingProvider _timeServiceManagerProvider = new();

    /// <summary>Whether <see cref="Setup"/> was called on the operator. This is reset when calling
    /// <see cref="Close"/>.</summary>
    private bool _setupCalled;

    private bool _initializeCalled;

    private bool _closed;

    private IStreamOperator<TOut>? _operator;

    public AbstractStreamOperatorTestHarness(
        IStreamOperator<TOut> @operator,
        int maxParallelism = 1,
        int parallelism = 1,
        int subtaskIndex = 0,
        OperatorID? operatorID = null)
        : this(
            SimpleOperatorFactory.Of(@operator)!, maxParallelism, parallelism, subtaskIndex, operatorID)
    {
        _operator = @operator;
    }

    public AbstractStreamOperatorTestHarness(
        IStreamOperator<TOut> @operator, TestEnvironment environment, OperatorID? operatorID = null)
        : this(SimpleOperatorFactory.Of(@operator)!, environment, operatorID)
    {
        _operator = @operator;
    }

    public AbstractStreamOperatorTestHarness(
        IStreamOperatorFactory<TOut> factory,
        int maxParallelism = 1,
        int parallelism = 1,
        int subtaskIndex = 0,
        OperatorID? operatorID = null)
        : this(
            factory,
            new TestEnvironment
            {
                TaskInfo = new TaskInfoImpl("MockTask", maxParallelism, subtaskIndex, parallelism, 0),
            },
            operatorID)
    {
    }

    public AbstractStreamOperatorTestHarness(
        IStreamOperatorFactory<TOut> factory, TestEnvironment environment, OperatorID? operatorID = null)
    {
        OperatorFactory = factory;
        Environment = environment;
        StreamConfig = new StreamConfig(environment.TaskConfiguration)
        {
            OperatorID = operatorID ?? new OperatorID(),
        };
        StreamConfig.SetStateBackendUsesManagedMemory(true);
        StreamConfig.SetManagedMemoryFractionOperatorOfUseCase(ManagedMemoryUseCase.StateBackend, 1.0);
        StreamConfig.SetManagedMemoryFractionOperatorOfUseCase(ManagedMemoryUseCase.Operator, 1.0);

        ProcessingTimeService.SetCurrentTime(0);
        _mockTask = new MockStreamTask(environment, ProcessingTimeService);
    }

    /// <summary>use this as default for tests</summary>
    public IStateBackend StateBackend { get; set; } = new HashMapStateBackend();

    public ICheckpointStorage CheckpointStorage { get; set; } = new JobManagerCheckpointStorage();

    public TestEnvironment Environment { get; }

    public ExecutionConfig ExecutionConfig => Environment.ExecutionConfig;

    public StreamConfig StreamConfig { get; }

    public long RestoredCheckpointId { get; set; }

    public IStreamOperatorFactory<TOut> OperatorFactory { get; }

    /// <summary>The operator, which has to be set up first if the harness has got a factory.</summary>
    public IStreamOperator<TOut> StreamOperator =>
        _operator ?? throw new InvalidOperationException("Setup() has not been called yet.");

    public AbstractStreamOperator<TOut> Operator => (AbstractStreamOperator<TOut>)StreamOperator;

    public TestProcessingTimeService ProcessingTimeService { get; } = new();

    public TestMailbox TaskMailbox => _mockTask.Mailbox;

    /// <summary>Get all the output from the task. This contains StreamRecords and Events
    /// interleaved.</summary>
    public ConcurrentQueue<object> Output { get; } = new();

    public IReadOnlyList<StreamRecord<TOut>> GetRecordOutput() => [.. Output.OfType<StreamRecord<TOut>>()];

    /// <summary>The elements of a side output, or null if it has not got any.</summary>
    public IReadOnlyList<StreamRecord<TSide>>? GetSideOutput<TSide>(OutputTag<TSide> tag) =>
        _sideOutputLists.TryGetValue(tag, out ConcurrentQueue<object>? elements)
            ? [.. elements.Cast<StreamRecord<TSide>>()]
            : null;

    /// <summary>Get the list of OUT values emitted by the operator.</summary>
    public IReadOnlyList<TOut> ExtractOutputValues() => [.. GetRecordOutput().Select(record => record.Value)];

    /// <summary>Creates the operator and gives it its task and its output.</summary>
    /// <param name="outputSerializer">Copies the elements that the operator emits. By default, the type of
    /// the first element decides.</param>
    public void Setup(TypeSerializer<TOut>? outputSerializer = null)
    {
        if (!_setupCalled)
        {
            var output = new MockOutput(this, outputSerializer);
            _operator = StreamOperatorFactoryUtil
                .CreateOperator(
                    OperatorFactory,
                    _mockTask,
                    StreamConfig,
                    output,
                    new OperatorEventDispatcherImpl(Environment.OperatorCoordinatorEventGateway))
                .Operator;
            _setupCalled = true;
        }
    }

    /// <summary>Calls <see cref="IStreamOperator.InitializeState"/>. Calls <see cref="Setup"/> if it was not
    /// called before.</summary>
    /// <param name="jobManagerOwnedState">the primary state (owned by JM)</param>
    /// <param name="taskLocalState">the (optional) local state (owned by TM) or null.</param>
    public void InitializeState(
        OperatorSubtaskState? jobManagerOwnedState, OperatorSubtaskState? taskLocalState = null)
    {
        if (_initializeCalled)
        {
            throw new InvalidOperationException(
                "TestHarness has already been initialized. Have you opened this harness before "
                    + "initializing it?");
        }
        Setup();

        if (jobManagerOwnedState is not null)
        {
            var taskStateManager = (TestTaskStateManager)Environment.TaskStateManager;
            taskStateManager.JobManagerTaskRestore =
                new JobManagerTaskRestore(RestoredCheckpointId, NewTaskStateSnapshot(jobManagerOwnedState));
            taskStateManager.LocalState =
                taskLocalState is null ? null : NewTaskStateSnapshot(taskLocalState);
        }

        StreamOperator.InitializeState(new StreamTaskStateInitializerImpl(
            Environment,
            StateBackend,
            new SubTaskInitializationMetricsBuilder(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()),
            _ttlTimeProvider,
            _timeServiceManagerProvider,
            IStreamTaskCancellationContext.AlwaysRunning()));
        _initializeCalled = true;
    }

    private TaskStateSnapshot NewTaskStateSnapshot(OperatorSubtaskState state) =>
        new(new Dictionary<OperatorID, OperatorSubtaskState> { [StreamOperator.OperatorID] = state });

    public void InitializeEmptyState() => InitializeState(null);

    /// <summary>Calls <see cref="IStreamOperator.Open"/>. This also calls <see cref="Setup"/> and
    /// <see cref="InitializeEmptyState"/> if the operator was not initialized before.</summary>
    public void Open()
    {
        if (!_initializeCalled)
        {
            InitializeEmptyState();
        }
        StreamOperator.Open();
    }

    /// <summary>Calls <see cref="IStreamOperator.PrepareSnapshotPreBarrier"/>.</summary>
    public void PrepareSnapshotPreBarrier(long checkpointId) =>
        StreamOperator.PrepareSnapshotPreBarrier(checkpointId);

    /// <summary>Calls <see cref="IStreamOperator.SnapshotState"/>.</summary>
    public OperatorSubtaskState Snapshot(long checkpointId, long timestamp) =>
        SnapshotWithLocalState(checkpointId, timestamp).JobManagerOwnedState;

    /// <summary>Calls <see cref="IStreamOperator.SnapshotState"/>.</summary>
    public OperatorSnapshotFinalizer SnapshotWithLocalState(
        long checkpointId, long timestamp, ISnapshotType? checkpointType = null)
    {
        CheckpointStorageLocationReference locationReference = CheckpointStorageLocationReference.Default;
        OperatorSnapshotFutures operatorStateResult = StreamOperator.SnapshotState(
            checkpointId,
            timestamp,
            new CheckpointOptions(checkpointType ?? CheckpointType.Checkpoint, locationReference),
            CheckpointStorage.CreateCheckpointStorage(Environment.JobID)
                .ResolveCheckpointStorageLocation(checkpointId, locationReference));

        return OperatorSnapshotFinalizer.Create(operatorStateResult);
    }

    /// <summary>Calls <see cref="FlinkNet.Api.Common.State.ICheckpointListener.NotifyCheckpointComplete"/> of
    /// the operator.</summary>
    public void NotifyOfCompletedCheckpoint(long checkpointId) =>
        StreamOperator.NotifyCheckpointComplete(checkpointId);

    /// <summary>Calls finish and close on the operator.</summary>
    public void Close()
    {
        _closed = true;
        ProcessingTimeService.ShutdownService();
        _setupCalled = false;
        if (_operator is not null)
        {
            _operator.Finish();
            _operator.Close();
        }
        _mockTask.Cancelables.Dispose();
    }

    /// <summary>Closes the operator if the test has not closed it yet.</summary>
    public void Dispose()
    {
        if (!_closed)
        {
            Close();
        }
        GC.SuppressFinalize(this);
    }

    public void AdvanceTime(long delta) => ProcessingTimeService.Advance(delta);

    public long ProcessingTime
    {
        get => ProcessingTimeService.GetCurrentProcessingTime();
        set => ProcessingTimeService.SetCurrentTime(value);
    }

    /// <summary>The time that decides whether state is expired.</summary>
    public long StateTtlProcessingTime
    {
        set => _ttlTimeProvider.Time = value;
    }

    public int NumProcessingTimeTimers() => _timeServiceManagerProvider.NumProcessingTimeTimers();

    public int NumEventTimeTimers() => _timeServiceManagerProvider.NumEventTimeTimers();

    /// <summary>Remembers the timers of the operator.</summary>
    private sealed class TimerCountingProvider : IInternalTimeServiceManager.IProvider
    {
        public Func<int> NumProcessingTimeTimers { get; private set; } = NoTimers;

        public Func<int> NumEventTimeTimers { get; private set; } = NoTimers;

        private static int NoTimers() => throw new NotSupportedException("The operator has no timers.");

        public IInternalTimeServiceManager<TKey> Create<TKey>(
            TaskIOMetricGroup taskIOMetricGroup,
            IPriorityQueueSetFactory factory,
            KeyGroupRange keyGroupRange,
            IKeyContext<TKey> keyContext,
            IProcessingTimeService processingTimeService,
            IEnumerable<KeyGroupStatePartitionStreamProvider> rawKeyedStates,
            IStreamTaskCancellationContext cancellationContext)
        {
            InternalTimeServiceManagerImpl<TKey> timeServiceManager = InternalTimeServiceManagerImpl.Create(
                taskIOMetricGroup,
                factory,
                keyGroupRange,
                keyContext,
                processingTimeService,
                rawKeyedStates,
                cancellationContext);
            NumProcessingTimeTimers = timeServiceManager.NumProcessingTimeTimers;
            NumEventTimeTimers = timeServiceManager.NumEventTimeTimers;
            return timeServiceManager;
        }
    }

    private sealed class MockOutput(
        AbstractStreamOperatorTestHarness<TOut> harness, TypeSerializer<TOut>? outputSerializer)
        : IOutput<StreamRecord<TOut>>
    {
        private TypeSerializer<TOut>? _outputSerializer = outputSerializer;

        public void EmitWatermark(Watermark mark) => harness.Output.Enqueue(mark);

        public void EmitWatermarkStatus(WatermarkStatus watermarkStatus) =>
            harness.Output.Enqueue(watermarkStatus);

        public void EmitLatencyMarker(LatencyMarker latencyMarker) => harness.Output.Enqueue(latencyMarker);

        public void EmitRecordAttributes(RecordAttributes recordAttributes) =>
            harness.Output.Enqueue(recordAttributes);

        public void EmitWatermark(WatermarkEvent watermark) => harness.Output.Enqueue(watermark);

        public void Collect(StreamRecord<TOut> element)
        {
            _outputSerializer ??= ((TypeInformation<TOut>)TypeExtractor.GetForObject(element.Value!))
                .CreateSerializer(harness.ExecutionConfig.SerializerConfig);
            harness.Output.Enqueue(Copy(element, _outputSerializer));
        }

        public void Collect<TSide>(OutputTag<TSide> outputTag, StreamRecord<TSide> record)
        {
            TypeSerializer<TSide> sideOutputSerializer =
                outputTag.TypeInfo.CreateSerializer(harness.ExecutionConfig.SerializerConfig);
            if (!harness._sideOutputLists.TryGetValue(outputTag, out ConcurrentQueue<object>? sideOutputList))
            {
                sideOutputList = new ConcurrentQueue<object>();
                harness._sideOutputLists.Add(outputTag, sideOutputList);
            }
            sideOutputList.Enqueue(Copy(record, sideOutputSerializer));
        }

        private static StreamRecord<T> Copy<T>(StreamRecord<T> element, TypeSerializer<T> serializer) =>
            element.Copy(serializer.Copy(element.Value));

        public void Close()
        {
            // ignore
        }
    }
}

/// <summary>Changes the parallelism of an operator that is tested with an
/// <see cref="AbstractStreamOperatorTestHarness{TOut}"/>.</summary>
public static class AbstractStreamOperatorTestHarness
{
    /// <summary>Returns the reshaped the state handles to include only those key-group states in the local
    /// key-group range and the operator states that would be assigned to the local subtask.</summary>
    public static OperatorSubtaskState RepartitionOperatorState(
        OperatorSubtaskState operatorStateHandles,
        int numKeyGroups,
        int oldParallelism,
        int newParallelism,
        int subtaskIndex)
    {
        KeyGroupRange localKeyGroupRange = KeyGroupRangeAssignment.ComputeKeyGroupRangeForOperatorIndex(
            numKeyGroups, newParallelism, subtaskIndex);

        return new OperatorSubtaskState
        {
            ManagedOperatorState = Repartition(operatorStateHandles.ManagedOperatorState),
            RawOperatorState = Repartition(operatorStateHandles.RawOperatorState),
            ManagedKeyedState = ExtractIntersectingState(operatorStateHandles.ManagedKeyedState),
            RawKeyedState = ExtractIntersectingState(operatorStateHandles.RawKeyedState),
        };

        StateObjectCollection<IOperatorStateHandle> Repartition(
            StateObjectCollection<IOperatorStateHandle> handles) =>
            handles.Count == 0
                ? []
                :
                [
                    .. RoundRobinOperatorStateRepartitioner.Instance.RepartitionState(
                        [.. handles.Select(handle => new[] { handle })],
                        oldParallelism,
                        newParallelism)[subtaskIndex],
                ];

        StateObjectCollection<IKeyedStateHandle> ExtractIntersectingState(
            StateObjectCollection<IKeyedStateHandle> handles) =>
        [
            .. handles
                .Select(handle => handle.GetIntersection(localKeyGroupRange))
                .OfType<IKeyedStateHandle>(),
        ];
    }

    /// <summary>
    /// Takes the different <see cref="OperatorSubtaskState"/> created by calling
    /// <see cref="AbstractStreamOperatorTestHarness{TOut}.Snapshot"/> on different instances of
    /// <see cref="AbstractStreamOperatorTestHarness{TOut}"/> (each one representing one subtask) and repacks
    /// them into a single <see cref="OperatorSubtaskState"/> so that the parallelism of the test can change
    /// arbitrarily (i.e. be able to scale both up and down).
    ///
    /// <para>After repacking the partial states, remember to use <see cref="RepartitionOperatorState"/> to
    /// reshape the state handles to include only those key-group states in the local key-group range and the
    /// operator states that would be assigned to the local subtask.</para>
    ///
    /// <para><b>NOTE: </b> each of the handles in the argument list is assumed to be from a single task of a
    /// single operator (i.e. chain length of one).</para>
    /// </summary>
    /// <param name="handles">the different states to be merged.</param>
    /// <returns>the resulting state.</returns>
    public static OperatorSubtaskState RepackageState(params OperatorSubtaskState[] handles) =>
        new()
        {
            ManagedOperatorState = [.. handles.SelectMany(handle => handle.ManagedOperatorState)],
            RawOperatorState = [.. handles.SelectMany(handle => handle.RawOperatorState)],
            ManagedKeyedState = [.. handles.SelectMany(handle => handle.ManagedKeyedState)],
            RawKeyedState = [.. handles.SelectMany(handle => handle.RawKeyedState)],
        };
}
