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

using FlinkNet.Annotations;
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.EventTime;
using FlinkNet.Api.Common.Operators;
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Configuration;
using FlinkNet.Core.Fs;
using FlinkNet.Core.Memory;
using FlinkNet.Metrics.Groups;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api.Graph;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Streaming.Util;
using FlinkNet.Util;
using Microsoft.Extensions.Logging;
using IProcessingTimeService = FlinkNet.Streaming.Runtime.Tasks.IProcessingTimeService;
using Watermark = FlinkNet.Streaming.Api.Watermarks.Watermark;

namespace FlinkNet.Streaming.Api.Operators;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>
/// Base class for all stream operators. Operators that contain a user function should extend the class
/// <see cref="AbstractUdfStreamOperator{TOut, TFunction}"/> instead (which is a specialized subclass of this
/// class).
///
/// <para>For concrete implementations, one of the following two interfaces must also be implemented, to mark
/// the operator as unary or binary: <see cref="IOneInputStreamOperator{TIn, TOut}"/> or
/// <see cref="ITwoInputStreamOperator{TIn1, TIn2, TOut}"/>.</para>
///
/// <para>Methods of <c>IStreamOperator</c> are guaranteed not to be called concurrently. Also, if using the
/// timer service, timer callbacks are also guaranteed not to be called concurrently with methods on
/// <c>IStreamOperator</c>.</para>
///
/// <para>PORT NOTE: the asynchronous processing of state follows with the state backends that support
/// it.</para>
/// </summary>
/// <typeparam name="TOut">The output type of the operator.</typeparam>
[PublicEvolving]
public abstract class AbstractStreamOperator<TOut>
    : IYieldingOperator<TOut>, ICheckpointedStreamOperator, IKeyContextHandler, IInternalCheckpointListener
{
    /// <summary>The logger used by the operator class and its subclasses.</summary>
    protected static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(AbstractStreamOperator<>));

    private readonly IOutputAdjustment<TOut> _outputAdjustment;

    // ---------------- runtime fields ------------------

    [NonSerialized]
    private IMailboxExecutor? _mailboxExecutor;

    [NonSerialized]
    private MailboxWatermarkProcessor? _watermarkProcessor;

    [NonSerialized]
    private IProcessingTimeService? _processingTimeService;

    protected AbstractStreamOperator()
        : this(null)
    {
    }

    protected AbstractStreamOperator(StreamOperatorParameters<TOut>? parameters)
        : this(parameters, OutputAdjustment.NoAdjustment<TOut>())
    {
    }

    protected AbstractStreamOperator(
        StreamOperatorParameters<TOut>? parameters, IOutputAdjustment<TOut> outputAdjustment)
    {
        ArgumentNullException.ThrowIfNull(outputAdjustment);
        _outputAdjustment = outputAdjustment;
        if (parameters is not null)
        {
            Setup(parameters);
        }
    }

    /// <summary>The task that contains this operator (and other operators in the same chain).</summary>
    [field: NonSerialized]
    public StreamTask ContainingTask { get; private set; } = null!;

    [field: NonSerialized]
    public StreamConfig OperatorConfig { get; private set; } = null!;

    [field: NonSerialized]
    protected IOutput<StreamRecord<TOut>> Output { get; private set; } = null!;

    [field: NonSerialized]
    protected IndexedCombinedWatermarkStatus CombinedWatermark { get; private set; } = null!;

    /// <summary>Returns a context that allows the operator to query information about the execution and also
    /// to interact with systems such as broadcast variables and managed state. This also allows to register
    /// timers.</summary>
    [VisibleForTesting]
    [field: NonSerialized]
    public StreamingRuntimeContext RuntimeContext { get; private set; } = null!;

    // ---------------- key/value state ------------------

    /// <summary>
    /// The selector for extracting a key from an element being processed. This is used to scope keyed state
    /// to a key. This is null if the operator is not a keyed operator.
    ///
    /// <para>This is for elements from the first input.</para>
    /// </summary>
    [field: NonSerialized]
    protected StatePartitioner? StateKeySelector1 { get; private set; }

    /// <summary>
    /// The selector for extracting a key from an element being processed. This is used to scope keyed state
    /// to a key. This is null if the operator is not a keyed operator.
    ///
    /// <para>This is for elements from the second input.</para>
    /// </summary>
    [field: NonSerialized]
    protected StatePartitioner? StateKeySelector2 { get; private set; }

    [field: NonSerialized]
    protected StreamOperatorStateHandler StateHandler { get; private set; } = null!;

    /// <summary>The timers of the operator. It is null for non-keyed operators.</summary>
    [field: NonSerialized]
    protected IInternalTimeServiceManager? TimeServiceManager { get; private set; }

    // --------------- Metrics ---------------------------

    /// <summary>Metric group for the operator.</summary>
    [field: NonSerialized]
    protected InternalOperatorMetricGroup Metrics { get; private set; } = null!;

    [field: NonSerialized]
    protected LatencyStats LatencyStats { get; private set; } = null!;

    // ---------------- time handler ------------------

    /// <summary>The <see cref="IProcessingTimeService"/> responsible for getting the current processing time
    /// and registering timers.</summary>
    [VisibleForTesting]
    public IProcessingTimeService ProcessingTimeService
    {
        get => _processingTimeService!;
        protected internal set
        {
            ArgumentNullException.ThrowIfNull(value);
            _processingTimeService = value;
        }
    }

    [field: NonSerialized]
    protected RecordAttributes LastRecordAttributes1 { get; private set; } = null!;

    [field: NonSerialized]
    protected RecordAttributes LastRecordAttributes2 { get; private set; } = null!;

    // ------------------------------------------------------------------------
    //  Life Cycle
    // ------------------------------------------------------------------------

    /// <summary>
    /// Sets up the operator with everything that the parameters contain.
    ///
    /// <para>PORT NOTE: Java sets the service for processing time after
    /// <see cref="Setup(StreamTask, StreamConfig, IOutput{StreamRecord{TOut}})"/>, so the
    /// <see cref="RuntimeContext"/> doesn't get it.</para>
    /// </summary>
    private protected void Setup(StreamOperatorParameters<TOut> parameters)
    {
        ProcessingTimeService = parameters.ProcessingTimeService;
        _mailboxExecutor = parameters.MailboxExecutor;
        Setup(parameters.ContainingTask, parameters.StreamConfig, parameters.Output);
    }

    protected internal virtual void Setup(
        StreamTask containingTask, StreamConfig config, IOutput<StreamRecord<TOut>> output)
    {
        IEnvironment environment = containingTask.Environment;
        ContainingTask = containingTask;
        OperatorConfig = config;
        Output = _outputAdjustment.Apply(output);
        Metrics = environment.MetricGroup.GetOrAddOperator(
            config.OperatorID, config.OperatorName, config.GetAdditionalMetricVariables());
        CombinedWatermark = IndexedCombinedWatermarkStatus.ForInputsCount(2);
        LatencyStats = CreateLatencyStats(environment.TaskManagerInfo.Configuration);

        RuntimeContext = new StreamingRuntimeContext(
            environment,
            environment.AccumulatorRegistry.UserMap,
            MetricGroup,
            OperatorID,
            ProcessingTimeService,
            null,
            environment.ExternalResourceInfoProvider);

        StateKeySelector1 = config.GetStatePartitioner(0);
        StateKeySelector2 = config.GetStatePartitioner(1);

        LastRecordAttributes1 = RecordAttributes.EmptyRecordAttributes;
        LastRecordAttributes2 = RecordAttributes.EmptyRecordAttributes;
    }

    private LatencyStats CreateLatencyStats(Configuration taskManagerConfig)
    {
        try
        {
            int historySize = taskManagerConfig.Get(MetricOptions.LatencyHistorySize);
            if (historySize <= 0)
            {
                Log.LogWarning(
                    "{Option} has been set to a value equal or below 0: {HistorySize}. Using default.",
                    MetricOptions.LatencyHistorySize,
                    historySize);
                historySize = MetricOptions.LatencyHistorySize.DefaultValue;
            }

            LatencyStats.Granularity granularity;
            try
            {
                granularity = taskManagerConfig.GetEnum<LatencyStats.Granularity>(
                    MetricOptions.LatencySourceGranularity);
            }
            catch (ArgumentException)
            {
                granularity = LatencyStats.Granularity.Operator;
                Log.LogWarning(
                    "Configured value {Value} option for {Option} is invalid. Defaulting to {Granularity}.",
                    taskManagerConfig.Get(MetricOptions.LatencySourceGranularity),
                    MetricOptions.LatencySourceGranularity.Key,
                    granularity);
            }

            return new LatencyStats(
                Metrics.TaskMetricGroup.AddGroup("latency"),
                historySize,
                ContainingTask.IndexInSubtaskGroup,
                OperatorID,
                granularity);
        }
        catch (Exception e)
        {
            Log.LogWarning(e, "An error occurred while instantiating latency metrics.");
            return new LatencyStats(
                UnregisteredMetricGroups.CreateUnregisteredTaskMetricGroup().AddGroup("latency"),
                1,
                0,
                new OperatorID(),
                LatencyStats.Granularity.Single);
        }
    }

    public virtual IOperatorMetricGroup MetricGroup => Metrics;

    /// <summary>Initialize necessary state components before initializing state components.</summary>
    protected virtual void BeforeInitializeStateHandler()
    {
    }

    public void InitializeState(IStreamTaskStateInitializer streamTaskStateManager)
    {
        TypeSerializer? keySerializer = OperatorConfig.GetStateKeySerializer();
        CloseableRegistry streamTaskCloseableRegistry = ContainingTask.Cancelables;

        IStreamOperatorStateContext context = streamTaskStateManager.StreamOperatorStateContext(
            OperatorID,
            GetType().Name.Split('`')[0],
            ProcessingTimeService,
            keySerializer,
            streamTaskCloseableRegistry,
            Metrics,
            OperatorConfig.GetManagedMemoryFractionOperatorUseCaseOfSlot(
                ManagedMemoryUseCase.StateBackend,
                RuntimeContext.JobConfiguration,
                RuntimeContext.TaskManagerRuntimeInfo.Configuration),
            IsUsingCustomRawKeyedState);
        StateHandler = new StreamOperatorStateHandler(context, ExecutionConfig, streamTaskCloseableRegistry);
        TimeServiceManager = context.InternalTimerServiceManager;

        BeforeInitializeStateHandler();
        StateHandler.InitializeOperatorState(this);
        RuntimeContext.SetKeyedStateStore(StateHandler.KeyedStateStore);
    }

    /// <summary>
    /// Indicates whether or not implementations of this class is writing to the raw keyed state streams on
    /// snapshots, using <see cref="SnapshotState(IStateSnapshotContext)"/>. If yes, subclasses should
    /// override this property to return true.
    ///
    /// <para>Subclasses need to explicitly indicate the use of raw keyed state because, internally, the
    /// <see cref="AbstractStreamOperator{TOut}"/> may attempt to read from it as well to restore heap-based
    /// timers and ultimately fail with read errors. By setting this flag to true, this allows the
    /// <see cref="AbstractStreamOperator{TOut}"/> to know that the data written in the raw keyed states were
    /// not written by the timer services, and skips the timer restore attempt.</para>
    ///
    /// <para>Please refer to FLINK-19741 for further details.</para>
    ///
    /// <para>TODO: this method can be removed once all timers are moved to be managed by state
    /// backends.</para>
    /// </summary>
    [Internal]
    protected virtual bool IsUsingCustomRawKeyedState => false;

    [Internal]
    public void SetMailboxExecutor(IMailboxExecutor mailboxExecutor) => _mailboxExecutor = mailboxExecutor;

    /// <summary>Can be overridden to enable splittable timers for this particular operator if config option
    /// is enabled. By default, splittable timers are disabled.</summary>
    /// <returns>true if splittable timers should be used (subject to
    /// <see cref="CheckpointingOptions.IsUnalignedCheckpointInterruptibleTimersEnabled"/>. false if
    /// splittable timers should never be used.</returns>
    [Internal]
    public virtual bool UseInterruptibleTimers(IReadableConfig config) => false;

    /// <summary>
    /// This method is called immediately before any elements are processed, it should contain the operator's
    /// initialization logic, e.g. state initialization.
    ///
    /// <para>The default implementation does nothing.</para>
    /// </summary>
    public virtual void Open()
    {
        if (TimeServiceManager is not null
            && UseInterruptibleTimers(ContainingTask.JobConfiguration)
            && CheckpointingOptions.IsUnalignedCheckpointInterruptibleTimersEnabled(
                ContainingTask.JobConfiguration))
        {
            Log.LogInformation(
                "Interruptible timers enabled for {Operator}", GetType().Name.Split('`')[0]);
            _watermarkProcessor =
                new MailboxWatermarkProcessor(Output, _mailboxExecutor!, TimeServiceManager);
        }
    }

    public virtual void Finish()
    {
    }

    public virtual void Close() => StateHandler?.Dispose();

    /// <summary>The default implementation does nothing and accepts the checkpoint. This is purely for
    /// subclasses to override.</summary>
    /// <inheritdoc/>
    public virtual void PrepareSnapshotPreBarrier(long checkpointId)
    {
    }

    public virtual OperatorSnapshotFutures SnapshotState(
        long checkpointId,
        long timestamp,
        CheckpointOptions checkpointOptions,
        ICheckpointStreamFactory factory) =>
        StateHandler.SnapshotState(
            this,
            TimeServiceManager,
            OperatorName,
            checkpointId,
            timestamp,
            checkpointOptions,
            factory,
            IsUsingCustomRawKeyedState);

    /// <summary>Stream operators with state, which want to participate in a snapshot need to override this
    /// hook method.</summary>
    /// <param name="context">context that provides information and means required for taking a
    /// snapshot</param>
    public virtual void SnapshotState(IStateSnapshotContext context)
    {
    }

    /// <summary>Stream operators with state which can be restored need to override this hook
    /// method.</summary>
    /// <param name="context">context that allows to register different states.</param>
    public virtual void InitializeState(IStateInitializationContext context)
    {
    }

    public virtual void NotifyCheckpointComplete(long checkpointId) =>
        StateHandler.NotifyCheckpointComplete(checkpointId);

    public virtual void NotifyCheckpointAborted(long checkpointId) =>
        StateHandler.NotifyCheckpointAborted(checkpointId);

    /// <summary>Tells the backend of the keyed state that a checkpoint is no longer needed. In Java, this is
    /// done by the <c>StreamOperatorWrapper</c>, which can't know the type of the keys in .NET.</summary>
    void IInternalCheckpointListener.NotifyCheckpointSubsumed(long checkpointId) =>
        (StateHandler?.KeyedStateBackend as IInternalCheckpointListener)
            ?.NotifyCheckpointSubsumed(checkpointId);

    // ------------------------------------------------------------------------
    //  Properties and Services
    // ------------------------------------------------------------------------

    /// <summary>The execution config defined on the execution environment of the job to which this operator
    /// belongs.</summary>
    public ExecutionConfig ExecutionConfig => ContainingTask.ExecutionConfig;

    /// <summary>The operator name. If the runtime context has been set, then the task name with subtask index
    /// is returned. Otherwise, the simple class name is returned.</summary>
    protected virtual string OperatorName =>
        RuntimeContext?.GetTaskInfo().TaskNameWithSubtasks ?? GetType().Name.Split('`')[0];

    /// <summary>Returns the backend for keyed state, or null if the operator is not keyed.</summary>
    /// <typeparam name="TKey">The type of the keys.</typeparam>
    public IKeyedStateBackend<TKey>? GetKeyedStateBackend<TKey>() =>
        (IKeyedStateBackend<TKey>?)StateHandler.KeyedStateBackend;

    [VisibleForTesting]
    public IOperatorStateBackend OperatorStateBackend => StateHandler.OperatorStateBackend;

    /// <summary>Creates a partitioned state handle, using the state backend configured for this
    /// task.</summary>
    /// <exception cref="InvalidOperationException">Thrown, if the operator is not keyed.</exception>
    protected TState GetPartitionedState<TState, TValue>(StateDescriptor<TState, TValue> stateDescriptor)
        where TState : IState =>
        GetPartitionedState(VoidNamespace.Instance, VoidNamespaceSerializer.Instance, stateDescriptor);

    protected TState GetOrCreateKeyedState<TNamespace, TState, TValue>(
        TypeSerializer<TNamespace> namespaceSerializer, StateDescriptor<TState, TValue> stateDescriptor)
        where TState : IState =>
        StateHandler.GetOrCreateKeyedState(namespaceSerializer, stateDescriptor);

    /// <summary>Creates a partitioned state handle, using the state backend configured for this
    /// task.</summary>
    /// <exception cref="InvalidOperationException">Thrown, if the operator is not keyed.</exception>
    public TState GetPartitionedState<TNamespace, TState, TValue>(
        TNamespace ns,
        TypeSerializer<TNamespace> namespaceSerializer,
        StateDescriptor<TState, TValue> stateDescriptor)
        where TState : IState =>
        StateHandler.GetPartitionedState(ns, namespaceSerializer, stateDescriptor);

    public virtual void SetKeyContextElement1(StreamRecord record) =>
        StateKeySelector1?.SetCurrentKey(record, StateHandler);

    public virtual void SetKeyContextElement2(StreamRecord record) =>
        StateKeySelector2?.SetCurrentKey(record, StateHandler);

    [Internal]
    public virtual bool HasKeyContext1 => StateKeySelector1 is not null;

    [Internal]
    public virtual bool HasKeyContext2 => StateKeySelector2 is not null;

    /// <summary>
    /// Sets the current key. This has no effect if the operator is not keyed.
    ///
    /// <para>PORT NOTE: the method can't be overridden, since the keys of records and timers are set directly
    /// at the state backend, which doesn't box them.</para>
    /// </summary>
    public void SetCurrentKey(object key) => StateHandler.SetCurrentKey(key);

    public object? CurrentKey => StateHandler.CurrentKey;

    /// <summary>Creates the keyed state of functions. It is null if the operator is not keyed, or if its
    /// state hasn't been initialized yet.</summary>
    public IKeyedStateStore? KeyedStateStore => StateHandler?.KeyedStateStore;

    // ------------------------------------------------------------------------
    //  Metrics
    // ------------------------------------------------------------------------

    // ------- One input stream
    public virtual void ProcessLatencyMarker(LatencyMarker latencyMarker) =>
        ReportOrForwardLatencyMarker(latencyMarker);

    // ------- Two input stream
    public virtual void ProcessLatencyMarker1(LatencyMarker latencyMarker) =>
        ReportOrForwardLatencyMarker(latencyMarker);

    public virtual void ProcessLatencyMarker2(LatencyMarker latencyMarker) =>
        ReportOrForwardLatencyMarker(latencyMarker);

    protected virtual void ReportOrForwardLatencyMarker(LatencyMarker marker)
    {
        // all operators are tracking latencies
        LatencyStats.ReportLatency(marker);

        // everything except sinks forwards latency markers
        Output.EmitLatencyMarker(marker);
    }

    // ------------------------------------------------------------------------
    //  Watermark handling
    // ------------------------------------------------------------------------

    /// <summary>
    /// Returns a <see cref="IInternalTimerService{TNamespace}"/> that can be used to query current processing
    /// time and event time and to set timers. An operator can have several timer services, where each has its
    /// own namespace serializer. Timer services are differentiated by the string key that is given when
    /// requesting them, if you call this method with the same key multiple times you will get the same timer
    /// service instance in subsequent requests.
    ///
    /// <para>Timers are always scoped to a key, the currently active key of a keyed stream operation. When a
    /// timer fires, this key will also be set as the currently active key.</para>
    ///
    /// <para>Each timer has attached metadata, the namespace. Different timer services can have a different
    /// namespace type. If you don't need namespace differentiation you can use
    /// <see cref="VoidNamespaceSerializer"/> as the namespace serializer.</para>
    /// </summary>
    /// <param name="name">The name of the requested timer service. If no service exists under the given name
    /// a new one will be created and returned.</param>
    /// <param name="namespaceSerializer">The serializer for the timer namespace.</param>
    /// <param name="triggerable">The <see cref="ITriggerable{TKey, TNamespace}"/> that should be invoked when
    /// timers fire</param>
    /// <typeparam name="TKey">The type of the keys of the operator.</typeparam>
    /// <typeparam name="TNamespace">The type of the timer namespace.</typeparam>
    public IInternalTimerService<TNamespace> GetInternalTimerService<TKey, TNamespace>(
        string name,
        TypeSerializer<TNamespace> namespaceSerializer,
        ITriggerable<TKey, TNamespace> triggerable)
    {
        if (TimeServiceManager is null)
        {
            throw new FlinkRuntimeException("The timer service has not been initialized.");
        }

        TypeSerializer keySerializer = StateHandler.KeySerializer
            ?? throw new InvalidOperationException("Timers can only be used on keyed operators.");
        if (TimeServiceManager is not IInternalTimeServiceManager<TKey> keyedTimeServiceManager)
        {
            throw new InvalidOperationException(
                $"The timer service '{name}' is for keys of the type {typeof(TKey)}, but the keys of the "
                    + $"operator have another type, since their serializer is a {keySerializer.GetType()}.");
        }

        return keyedTimeServiceManager.GetInternalTimerService(
            name, (TypeSerializer<TKey>)keySerializer, namespaceSerializer, triggerable);
    }

    public virtual void ProcessWatermark(Watermark mark)
    {
        if (_watermarkProcessor is not null)
        {
            _watermarkProcessor.EmitWatermarkInsideMailbox(mark);
        }
        else
        {
            TimeServiceManager?.AdvanceWatermark(mark);
            Output.EmitWatermark(mark);
        }
    }

    private void ProcessWatermark(Watermark mark, int index)
    {
        if (CombinedWatermark.UpdateWatermark(index, mark.Timestamp))
        {
            ProcessWatermark(new Watermark(CombinedWatermark.CombinedWatermark));
        }
    }

    public virtual void ProcessWatermark1(Watermark mark) => ProcessWatermark(mark, 0);

    public virtual void ProcessWatermark2(Watermark mark) => ProcessWatermark(mark, 1);

    public virtual void ProcessWatermarkStatus(WatermarkStatus watermarkStatus) =>
        Output.EmitWatermarkStatus(watermarkStatus);

    protected virtual void ProcessWatermarkStatus(WatermarkStatus watermarkStatus, int index)
    {
        bool wasIdle = CombinedWatermark.IsIdle;
        if (CombinedWatermark.UpdateStatus(index, watermarkStatus.IsIdle))
        {
            ProcessWatermark(new Watermark(CombinedWatermark.CombinedWatermark));
        }

        if (wasIdle != CombinedWatermark.IsIdle)
        {
            Output.EmitWatermarkStatus(watermarkStatus);
        }
    }

    public void ProcessWatermarkStatus1(WatermarkStatus watermarkStatus) =>
        ProcessWatermarkStatus(watermarkStatus, 0);

    public void ProcessWatermarkStatus2(WatermarkStatus watermarkStatus) =>
        ProcessWatermarkStatus(watermarkStatus, 1);

    public virtual OperatorID OperatorID => OperatorConfig.OperatorID;

    [Experimental]
    public virtual OperatorAttributes OperatorAttributes => new OperatorAttributesBuilder().Build();

    [Experimental]
    public virtual void ProcessRecordAttributes(RecordAttributes recordAttributes) =>
        Output.EmitRecordAttributes(new RecordAttributesBuilder([recordAttributes]).Build());

    [Experimental]
    public virtual void ProcessRecordAttributes1(RecordAttributes recordAttributes)
    {
        LastRecordAttributes1 = recordAttributes;
        Output.EmitRecordAttributes(
            new RecordAttributesBuilder([LastRecordAttributes1, LastRecordAttributes2]).Build());
    }

    [Experimental]
    public virtual void ProcessRecordAttributes2(RecordAttributes recordAttributes)
    {
        LastRecordAttributes2 = recordAttributes;
        Output.EmitRecordAttributes(
            new RecordAttributesBuilder([LastRecordAttributes1, LastRecordAttributes2]).Build());
    }

    [Experimental]
    public virtual void ProcessWatermark(WatermarkEvent watermark) => Output.EmitWatermark(watermark);

    [Experimental]
    public virtual void ProcessWatermark1(WatermarkEvent watermark) => Output.EmitWatermark(watermark);

    [Experimental]
    public virtual void ProcessWatermark2(WatermarkEvent watermark) => Output.EmitWatermark(watermark);
}
