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

using System.Diagnostics;
using FlinkNet.Annotations;
using FlinkNet.Api.Common.EventTime;
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils.Base.Arrays;
using FlinkNet.Api.Common.Watermarks;
using FlinkNet.Api.Connector.Source;
using FlinkNet.Configuration;
using FlinkNet.Core.Io;
using FlinkNet.Metrics.Groups;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Io;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Runtime.Operators.Coordination;
using FlinkNet.Runtime.Source.Event;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api.Graph;
using FlinkNet.Streaming.Api.Operators.Source;
using FlinkNet.Streaming.Api.Operators.Util;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Util;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Streaming.Api.Operators;

using Configuration = FlinkNet.Configuration.Configuration;
using IProcessingTimeService = FlinkNet.Streaming.Runtime.Tasks.IProcessingTimeService;
using Watermark = FlinkNet.Streaming.Api.Watermarks.Watermark;

/// <summary>
/// The part of a <see cref="SourceOperator{TOut,TSplit}"/> that doesn't depend on the type of the splits.
///
/// <para>PORT NOTE: stands in for Java's <c>SourceOperator&lt;OUT, ?&gt;</c>.</para>
/// </summary>
/// <typeparam name="TOut">The output type of the operator.</typeparam>
[Internal]
public abstract class SourceOperator<TOut>
    : AbstractStreamOperator<TOut>, IOperatorEventHandler, IPushingAsyncDataInput<TOut>
{
    private protected SourceOperator(StreamOperatorParameters<TOut> parameters)
        : base(parameters)
    {
    }

    public abstract InternalSourceReaderMetricGroup SourceMetricGroup { get; }

    /// <summary>
    /// Initializes the reader. The code from this method should ideally happen in the constructor or in the
    /// operator factory even. It has to happen here at a slightly later stage, because of the lazy metric
    /// initialization.
    ///
    /// <para>Calling this method explicitly is an optional way to have the reader initialization a bit
    /// earlier than in Open(), as needed by the <see cref="SourceOperatorStreamTask{T}"/></para>
    /// </summary>
    public abstract void InitReader();

    /// <summary>Whether the reader is an <see cref="IExternallyInducedSourceReader{T,TSplit}"/>.</summary>
    internal abstract bool IsExternallyInduced { get; }

    /// <summary>Asks an externally induced reader whether it wants to have a checkpoint.</summary>
    /// <returns>The ID of the checkpoint, or null.</returns>
    internal abstract long? ShouldTriggerCheckpoint();

    /// <summary>Ends the source although it could still have records.</summary>
    /// <param name="mode">Whether the job ends for good, or goes on later from a savepoint.</param>
    /// <returns>A future that is completed by the thread of the task when the source has ended.</returns>
    public abstract Task Stop(StopMode mode);

    public abstract DataInputStatus EmitNext(IDataOutput<TOut> output);

    public abstract Task GetAvailableFuture();

    public abstract void HandleOperatorEvent(IOperatorEvent @event);
}

/// <summary>
/// Base source operator only used for integrating the source reader which is proposed by FLIP-27. It
/// implements the interface of <see cref="IPushingAsyncDataInput{T}"/> which is naturally compatible with one
/// input processing in runtime stack.
///
/// <para>PORT NOTE: the readers can't emit the declared watermarks of the DataStream API v2 yet.</para>
/// </summary>
/// <typeparam name="TOut">The output type of the operator.</typeparam>
/// <typeparam name="TSplit">The type of the splits.</typeparam>
[Internal]
public class SourceOperator<TOut, TSplit>
    : SourceOperator<TOut>, TimestampsAndWatermarks.IWatermarkUpdateListener
    where TSplit : ISourceSplit
{
    /// <summary>Internal for unit test.</summary>
    internal static readonly ListStateDescriptor<byte[]> SplitsStateDesc =
        new("SourceReaderState", PrimitiveArraySerializer<byte>.Instance);

    /// <summary>The factory for the source reader. This is a workaround, because currently the SourceReader
    /// must be lazily initialized, which is mainly because the metrics groups that the reader relies on is
    /// lazily initialized.</summary>
    private readonly Func<ISourceReaderContext, ISourceReader<TOut, TSplit>> _readerFactory;

    /// <summary>The event gateway through which this operator talks to its coordinator.</summary>
    private readonly IOperatorEventGateway _operatorEventGateway;

    /// <summary>The serializer for the splits, applied to the split types before storing them in the reader
    /// state.</summary>
    private readonly ISimpleVersionedSerializer<TSplit> _splitSerializer;

    /// <summary>The factory for timestamps and watermark generators.</summary>
    private readonly IWatermarkStrategy<TOut> _watermarkStrategy;

    private readonly WatermarkAlignmentParams _watermarkAlignmentParams;

    /// <summary>The Flink configuration.</summary>
    private readonly Configuration _configuration;

    /// <summary>Host name of the machine where the operator runs, to support locality aware work
    /// assignment.</summary>
    private readonly string _localHostname;

    /// <summary>Whether to emit intermediate watermarks or only one final watermark at the end of
    /// input.</summary>
    private readonly bool _emitProgressiveWatermarks;

    private readonly bool _allowUnalignedSourceSplits;

    private readonly int _watermarkBufferSize;

    private readonly Func<bool> _canEmitBatchOfRecords;

    private readonly bool _supportsSplitReassignmentOnRecovery;

    // ---- lazily initialized fields (these fields are the "hot" fields) ----

    /// <summary>The source reader that does most of the work.</summary>
    private ISourceReader<TOut, TSplit>? _sourceReader;

    private IReaderOutput<TOut>? _currentMainOutput;

    private IDataOutput<TOut>? _lastInvokedOutput;

    private bool _idle;

    /// <summary>The state that holds the currently assigned splits.</summary>
    private IListState<TSplit>? _readerState;

    /// <summary>The event time and watermarking logic. Ideally this would be eagerly passed into this
    /// operator, but we currently need to instantiate this lazily, because the metric groups exist only
    /// later.</summary>
    private ITimestampsAndWatermarks<TOut>? _eventTimeLogic;

    /// <summary>A mode to control the behaviour of the <see cref="EmitNext"/> method.</summary>
    private OperatingMode _operatingMode = OperatingMode.OutputNotInitialized;

    /// <summary>The timestamp when <see cref="_operatingMode"/> was last changed.</summary>
    private long _operatingModeChangeTs = Environment.TickCount64;

    private readonly TaskCompletionSource _finished = new();

    private readonly SourceOperatorAvailabilityHelper _availabilityHelper = new();

    private readonly List<TSplit> _splitsToInitializeOutput = [];

    private readonly HashSet<string> _currentlyPausedSplits = [];

    private readonly HashSet<string> _currentlyIdleSplits = [];

    /// <summary>Completed by the first checkpoint, or null if the source doesn't have to wait for
    /// one.</summary>
    private TaskCompletionSource? _firstCheckpoint;

    private readonly Dictionary<string, InternalSourceSplitMetricGroup> _splitMetricGroups = [];

    private InternalSourceReaderMetricGroup _sourceMetricGroup = null!;

    private long _currentMaxDesiredWatermark = Watermark.MaxWatermark.Timestamp;

    /// <summary><see cref="_currentMaxDesiredWatermark"/> is checked against the minimum of sample split
    /// watermarks.</summary>
    private readonly Dictionary<string, WatermarkSampler> _sampledSplitWatermarks = [];

    private readonly WatermarkSampler _sampledLatestWatermark;

    /// <summary>Can be not completed only in <see cref="OperatingMode.WaitingForAlignment"/> mode.</summary>
    private TaskCompletionSource _alignment = new();

    private LatencyMarkerEmitter? _latencyMarkerEmitter;

    /// <summary><see cref="PausableRelativeClock"/> tracking activity of the operator's main input. It's
    /// paused on backpressure. Note, each split output has its own independent
    /// <see cref="PausableRelativeClock"/>.</summary>
    private PausableRelativeClock? _mainInputActivityClock;

    /// <param name="parameters">The parameters of all operators.</param>
    /// <param name="readerFactory">Creates the reader.</param>
    /// <param name="operatorEventGateway">Sends events to the coordinator.</param>
    /// <param name="splitSerializer">Serializes splits.</param>
    /// <param name="watermarkStrategy">Creates the timestamps and watermarks.</param>
    /// <param name="timeService">The service for timers.</param>
    /// <param name="configuration">The configuration of the TaskManager.</param>
    /// <param name="localHostname">The name of the host for the coordinator.</param>
    /// <param name="emitProgressiveWatermarks">Whether to emit watermarks before the end of the
    /// input.</param>
    /// <param name="canEmitBatchOfRecords">Whether the operator can emit another record without giving the
    /// control back to the task.</param>
    /// <param name="supportsSplitReassignmentOnRecovery">Whether the coordinator assigns the restored splits
    /// again.</param>
    /// <param name="pauseSourcesUntilFirstCheckpoint">Whether a restored source waits for the first
    /// checkpoint before it emits records.</param>
    public SourceOperator(
        StreamOperatorParameters<TOut> parameters,
        Func<ISourceReaderContext, ISourceReader<TOut, TSplit>> readerFactory,
        IOperatorEventGateway operatorEventGateway,
        ISimpleVersionedSerializer<TSplit> splitSerializer,
        IWatermarkStrategy<TOut> watermarkStrategy,
        IProcessingTimeService timeService,
        Configuration configuration,
        string localHostname,
        bool emitProgressiveWatermarks,
        Func<bool> canEmitBatchOfRecords,
        bool supportsSplitReassignmentOnRecovery,
        bool pauseSourcesUntilFirstCheckpoint)
        : base(parameters)
    {
        _readerFactory = readerFactory;
        _operatorEventGateway = operatorEventGateway;
        _splitSerializer = splitSerializer;
        _watermarkStrategy = watermarkStrategy;
        ProcessingTimeService = timeService;
        _configuration = configuration;
        _localHostname = localHostname;
        _emitProgressiveWatermarks = emitProgressiveWatermarks;
        _canEmitBatchOfRecords = canEmitBatchOfRecords;
        _supportsSplitReassignmentOnRecovery = supportsSplitReassignmentOnRecovery;
        _watermarkAlignmentParams = watermarkStrategy.GetAlignmentParameters();
        _allowUnalignedSourceSplits = configuration.Get(PipelineOptions.AllowUnalignedSourceSplits);
        _watermarkBufferSize = configuration.Get(PipelineOptions.WatermarkAlignmentBufferSize);
        _sampledLatestWatermark = new WatermarkSampler(_watermarkBufferSize);
        _alignment.SetResult();
        _firstCheckpoint = pauseSourcesUntilFirstCheckpoint ? new TaskCompletionSource() : null;
        Log.LogInformation(
            "SourceOperator initialized, wait for 1st checkpoint: {WaitingForCheckpoint}",
            pauseSourcesUntilFirstCheckpoint);
    }

    private enum OperatingMode
    {
        Reading,
        WaitingForAlignment,
        OutputNotInitialized,
        SourceDrained,
        SourceStopped,
        DataFinished,
    }

    protected internal override void Setup(
        StreamTask containingTask, StreamConfig config, IOutput<StreamRecord<TOut>> output)
    {
        base.Setup(containingTask, config, output);
        _sourceMetricGroup = InternalSourceReaderMetricGroup.Wrap(Metrics);
        // Metric "numRecordsIn" & "numBytesIn" is defined as the total number of records/bytes read from the
        // external system in FLIP-33, reuse them for task to account for traffic with external system
        Metrics.IOMetricGroup.ReuseInputMetricsForTask();
        Metrics.IOMetricGroup.ReuseBytesInputMetricsForTask();
    }

    public override void InitReader() =>
        _sourceReader ??= _readerFactory(new SourceReaderContext(this) { RuntimeContext = RuntimeContext });

    public override InternalSourceReaderMetricGroup SourceMetricGroup => _sourceMetricGroup;

    private InternalSourceSplitMetricGroup GetOrCreateSplitMetricGroup(string splitId)
    {
        if (!_splitMetricGroups.TryGetValue(splitId, out InternalSourceSplitMetricGroup? splitMetricGroup))
        {
            var splitWatermarks = new WatermarkSampler(_watermarkBufferSize);
            _sampledSplitWatermarks.Add(splitId, splitWatermarks);
            splitMetricGroup = InternalSourceSplitMetricGroup.Wrap(
                MetricGroup, ProcessingTimeService.Clock, splitId, () => splitWatermarks.Latest);
            splitMetricGroup.MarkSplitStart();
            _splitMetricGroups.Add(splitId, splitMetricGroup);
        }
        return splitMetricGroup;
    }

    [VisibleForTesting]
    internal InternalSourceSplitMetricGroup? GetSplitMetricGroup(string splitId) =>
        _splitMetricGroups.GetValueOrDefault(splitId);

    public override void Open()
    {
        _mainInputActivityClock = new PausableRelativeClock(ProcessingTimeService.Clock);
        TaskIOMetricGroup taskIOMetricGroup = Metrics.TaskIOMetricGroup;
        taskIOMetricGroup.RegisterBackPressureListener(_mainInputActivityClock);

        InitReader();

        _eventTimeLogic = _emitProgressiveWatermarks
            ? TimestampsAndWatermarks.CreateProgressiveEventTimeLogic(
                _watermarkStrategy,
                _sourceMetricGroup,
                ProcessingTimeService,
                ExecutionConfig.AutoWatermarkInterval,
                _mainInputActivityClock,
                ProcessingTimeService.Clock,
                taskIOMetricGroup)
            : TimestampsAndWatermarks.CreateNoOpEventTimeLogic(
                _watermarkStrategy, _sourceMetricGroup, _mainInputActivityClock);

        // restore the state if necessary.
        List<TSplit> splits = [.. _readerState!.Get() ?? []];
        if (splits.Count > 0 && !_supportsSplitReassignmentOnRecovery)
        {
            Log.LogInformation("Restoring state for {NumSplits} split(s) to reader.", splits.Count);
            CreateMetricGroupForSplits(splits);
            _splitsToInitializeOutput.AddRange(splits);
            _sourceReader!.AddSplits(splits);
        }

        // Register the reader to the coordinator.
        _operatorEventGateway.SendEventToCoordinator(
            ReaderRegistrationEvent.CreateReaderRegistrationEvent(
                RuntimeContext.GetTaskInfo().IndexOfThisSubtask,
                _localHostname,
                _supportsSplitReassignmentOnRecovery ? splits : [],
                _splitSerializer));

        _sourceMetricGroup.IdlingStarted();
        // Start the reader after registration, sending messages in start is allowed.
        _sourceReader!.Start();

        _eventTimeLogic.StartPeriodicWatermarkEmits();
    }

    public override void Finish()
    {
        StopInternalServices();
        base.Finish();
        FutureUtils.Complete(_finished);
    }

    private void StopInternalServices()
    {
        _eventTimeLogic?.StopPeriodicWatermarkEmits();
        _latencyMarkerEmitter?.Dispose();
    }

    public override Task Stop(StopMode mode)
    {
        switch (_operatingMode)
        {
            case OperatingMode.WaitingForAlignment:
            case OperatingMode.OutputNotInitialized:
            case OperatingMode.Reading:
                SetOperatingMode(
                    mode == StopMode.Drain ? OperatingMode.SourceDrained : OperatingMode.SourceStopped);
                _availabilityHelper.ForceStop();
                if (_operatingMode == OperatingMode.SourceStopped)
                {
                    StopInternalServices();
                    FutureUtils.Complete(_finished);
                }
                break;
        }
        return _finished.Task;
    }

    /// <summary>
    /// Closes the reader and gives the state back.
    ///
    /// <para>PORT NOTE: if closing the reader fails, the state is given back nevertheless. In Java, it
    /// isn't.</para>
    /// </summary>
    public override void Close() =>
        IOUtils.RunAll(
        [
            () =>
            {
                if (_mainInputActivityClock is not null)
                {
                    Metrics.TaskIOMetricGroup.UnregisterBackPressureListener(_mainInputActivityClock);
                }
            },
            () => _sourceReader?.Dispose(),
            base.Close,
        ]);

    public override DataInputStatus EmitNext(IDataOutput<TOut> output)
    {
        // guarding an assumptions we currently make due to the fact that certain classes assume a constant
        // output, this assumption does not need to stand if we emitted all records. In that case the output
        // will change to FinishedDataOutput
        Debug.Assert(
            _lastInvokedOutput == output
                || _lastInvokedOutput is null
                || _operatingMode == OperatingMode.DataFinished);

        // short circuit the hot path. Without this short circuit (Reading handled in the switch/case)
        // InputBenchmark.mapSink was showing a performance regression.
        if (_operatingMode != OperatingMode.Reading)
        {
            return EmitNextNotReading(output);
        }

        InputStatus status;
        do
        {
            status = _sourceReader!.PollNext(_currentMainOutput!);
        }
        while (status == InputStatus.MoreAvailable
            && _canEmitBatchOfRecords()
            && !ShouldWaitForAlignment);
        return ConvertToInternalStatus(status);
    }

    private DataInputStatus EmitNextNotReading(IDataOutput<TOut> output)
    {
        switch (_operatingMode)
        {
            case OperatingMode.OutputNotInitialized:
                if (_firstCheckpoint is not null)
                {
                    return DataInputStatus.NothingAvailable;
                }
                if (_watermarkAlignmentParams.IsEnabled)
                {
                    // Only wrap the output when watermark alignment is enabled, as otherwise this introduces
                    // a small performance regression (probably because of an extra virtual call)
                    ProcessingTimeService.ScheduleWithFixedDelay(
                        _ => SampleAndEmitLatestWatermark(),
                        _watermarkAlignmentParams.UpdateInterval,
                        _watermarkAlignmentParams.UpdateInterval);
                }
                InitializeMainOutput(output);
                return ConvertToInternalStatus(_sourceReader!.PollNext(_currentMainOutput!));
            case OperatingMode.SourceStopped:
                SetOperatingMode(OperatingMode.DataFinished);
                _sourceMetricGroup.IdlingStarted();
                return DataInputStatus.Stopped;
            case OperatingMode.SourceDrained:
                // PORT NOTE: Java returns this again and again while the source still waits for its first
                // checkpoint. If that checkpoint is the savepoint with which the job stops, all operators
                // of the task are finished twice: before the savepoint and once more after it.
                SetOperatingMode(OperatingMode.DataFinished);
                _sourceMetricGroup.IdlingStarted();
                return DataInputStatus.EndOfData;
            case OperatingMode.DataFinished:
                if (_watermarkAlignmentParams.IsEnabled)
                {
                    // PORT NOTE: Java also creates the main output if the source has ended before it could
                    // emit anything. Nothing here needs it, and it would start the latency markers.
                    _sampledLatestWatermark.AddLatest(Watermark.MaxWatermark.Timestamp);
                    SampleAndEmitLatestWatermark();
                }
                _sourceMetricGroup.IdlingStarted();
                return DataInputStatus.EndOfInput;
            case OperatingMode.WaitingForAlignment:
                CheckState(!_alignment.Task.IsCompleted && ShouldWaitForAlignment);
                return ConvertToInternalStatus(InputStatus.NothingAvailable);
            default:
                throw new InvalidOperationException("Unknown operating mode: " + _operatingMode);
        }
    }

    private void InitializeMainOutput(IDataOutput<TOut> output)
    {
        _currentMainOutput = _eventTimeLogic!.CreateMainOutput(output, this);
        InitializeLatencyMarkerEmitter(output);
        _lastInvokedOutput = output;
        // Create per-split output for pending splits added before main output is initialized
        CreateOutputForSplits(_splitsToInitializeOutput);
        SetOperatingMode(OperatingMode.Reading);
    }

    private void InitializeLatencyMarkerEmitter(IDataOutput<TOut> output)
    {
        long latencyTrackingInterval = ExecutionConfig.IsLatencyTrackingConfigured
            ? ExecutionConfig.LatencyTrackingInterval
            : (long)ContainingTask.Environment.TaskManagerInfo.Configuration
                .Get(MetricOptions.LatencyInterval).TotalMilliseconds;
        if (latencyTrackingInterval > 0)
        {
            _latencyMarkerEmitter = new LatencyMarkerEmitter(
                ProcessingTimeService,
                output.EmitLatencyMarker,
                latencyTrackingInterval,
                OperatorID,
                RuntimeContext.GetTaskInfo().IndexOfThisSubtask);
        }
    }

    private DataInputStatus ConvertToInternalStatus(InputStatus inputStatus)
    {
        switch (inputStatus)
        {
            case InputStatus.MoreAvailable:
                return DataInputStatus.MoreAvailable;
            case InputStatus.NothingAvailable:
                _sourceMetricGroup.IdlingStarted();
                return DataInputStatus.NothingAvailable;
            case InputStatus.EndOfInput:
                SetOperatingMode(OperatingMode.DataFinished);
                _sourceMetricGroup.IdlingStarted();
                return DataInputStatus.EndOfData;
            default:
                throw new ArgumentException("Unknown input status: " + inputStatus, nameof(inputStatus));
        }
    }

    private void SampleAndEmitLatestWatermark()
    {
        foreach (WatermarkSampler splitWatermarks in _sampledSplitWatermarks.Values)
        {
            splitWatermarks.Sample();
        }
        _sampledLatestWatermark.Sample();
        // as we updated sampled latest watermarks, we should check watermark alignment status
        CheckWatermarkAlignment();
        CheckSplitWatermarkAlignment();

        long latestWatermark = _sampledLatestWatermark.Latest;
        if (latestWatermark != Watermark.Uninitialized.Timestamp)
        {
            _operatorEventGateway.SendEventToCoordinator(
                new ReportedWatermarkEvent(_idle ? Watermark.MaxWatermark.Timestamp : latestWatermark));
        }
    }

    public override void SnapshotState(IStateSnapshotContext context)
    {
        if (_firstCheckpoint is not null)
        {
            StopWaitingForCheckpoint();
            Log.LogInformation("Source un-paused (checkpoint barrier received)");
        }

        long checkpointId = context.CheckpointId;
        Log.LogDebug("Taking a snapshot for checkpoint {CheckpointId}", checkpointId);
        _readerState!.Update(_sourceReader!.SnapshotState(checkpointId));
    }

    private void StopWaitingForCheckpoint()
    {
        TaskCompletionSource? firstCheckpoint = _firstCheckpoint;
        _firstCheckpoint = null;
        FutureUtils.Complete(firstCheckpoint);
    }

    public override Task GetAvailableFuture()
    {
        switch (_operatingMode)
        {
            case OperatingMode.WaitingForAlignment:
                return _availabilityHelper.Update(_alignment.Task);
            case OperatingMode.OutputNotInitialized:
                return _availabilityHelper.Update(_firstCheckpoint?.Task ?? _sourceReader!.IsAvailable());
            case OperatingMode.Reading:
                return _availabilityHelper.Update(_sourceReader!.IsAvailable());
            case OperatingMode.SourceStopped:
            case OperatingMode.SourceDrained:
            case OperatingMode.DataFinished:
                return IAvailabilityProvider.Available;
            default:
                throw new InvalidOperationException("Unknown operating mode: " + _operatingMode);
        }
    }

    public override void InitializeState(IStateInitializationContext context)
    {
        base.InitializeState(context);
        _readerState = new SimpleVersionedListState<TSplit>(
            context.OperatorStateStore.GetListState(SplitsStateDesc), _splitSerializer);
        if (_firstCheckpoint is not null && !context.IsRestored)
        {
            Log.LogDebug("Not a recovery, won't wait for the checkpoint to emit records");
            StopWaitingForCheckpoint();
        }
    }

    public override void NotifyCheckpointComplete(long checkpointId)
    {
        base.NotifyCheckpointComplete(checkpointId);
        _sourceReader!.NotifyCheckpointComplete(checkpointId);
    }

    public override void NotifyCheckpointAborted(long checkpointId)
    {
        base.NotifyCheckpointAborted(checkpointId);
        _sourceReader!.NotifyCheckpointAborted(checkpointId);
    }

    public override void HandleOperatorEvent(IOperatorEvent @event)
    {
        switch (@event)
        {
            case WatermarkAlignmentEvent watermarkAlignmentEvent:
                _currentMaxDesiredWatermark = watermarkAlignmentEvent.MaxWatermark;
                _sourceMetricGroup.UpdateMaxDesiredWatermark(_currentMaxDesiredWatermark);
                CheckWatermarkAlignment();
                CheckSplitWatermarkAlignment();
                break;
            case AddSplitEvent<TSplit> addSplitEvent:
                HandleAddSplitsEvent(addSplitEvent);
                break;
            case SourceEventWrapper sourceEventWrapper:
                _sourceReader!.HandleSourceEvents(sourceEventWrapper.SourceEvent);
                break;
            case NoMoreSplitsEvent:
                _sourceReader!.NotifyNoMoreSplits();
                break;
            case IsProcessingBacklogEvent isProcessingBacklogEvent:
                _eventTimeLogic?.EmitImmediateWatermark();
                Output.EmitRecordAttributes(
                    new RecordAttributesBuilder([])
                        .SetBacklog(isProcessingBacklogEvent.IsProcessingBacklog)
                        .Build());
                break;
            default:
                throw new InvalidOperationException("Received unexpected operator event " + @event);
        }
    }

    private void HandleAddSplitsEvent(AddSplitEvent<TSplit> @event)
    {
        List<TSplit> newSplits;
        try
        {
            newSplits = @event.GetSplits(_splitSerializer);
        }
        catch (IOException e)
        {
            throw new FlinkRuntimeException("Failed to deserialize the splits.", e);
        }

        if (_operatingMode == OperatingMode.OutputNotInitialized)
        {
            // For splits arrived before the main output is initialized, store them into the pending list.
            // Outputs of these splits will be created once the main output is ready.
            _splitsToInitializeOutput.AddRange(newSplits);
        }
        else
        {
            // Create output directly for new splits if the main output is already initialized.
            CreateOutputForSplits(newSplits);
        }
        _sourceReader!.AddSplits(newSplits);
        CreateMetricGroupForSplits(newSplits);
    }

    private void CreateOutputForSplits(List<TSplit> newSplits)
    {
        foreach (TSplit split in newSplits)
        {
            _currentMainOutput!.CreateOutputForSplit(split.SplitId);
        }
    }

    private void CreateMetricGroupForSplits(List<TSplit> newSplits)
    {
        foreach (TSplit split in newSplits)
        {
            GetOrCreateSplitMetricGroup(split.SplitId);
        }
    }

    public void UpdateIdle(bool isIdle) => _idle = isIdle;

    public void UpdateCurrentEffectiveWatermark(long watermark)
    {
        _sampledLatestWatermark.AddLatest(watermark);
        CheckWatermarkAlignment();
    }

    public void UpdateCurrentSplitWatermark(string splitId, long watermark)
    {
        _sampledSplitWatermarks[splitId].AddLatest(watermark);
        if (!_currentlyIdleSplits.Contains(splitId))
        {
            MaybePauseSplit(splitId);
        }
    }

    private void MaybePauseSplit(string splitId)
    {
        // the oldest sample can be only updated after adding new latest if sampling capacity is 0, but we
        // still need to handle that
        if (_sampledSplitWatermarks[splitId].OldestSample > _currentMaxDesiredWatermark
            && !_currentlyPausedSplits.Contains(splitId))
        {
            PauseOrResumeSplits([splitId], []);
            _currentlyPausedSplits.Add(splitId);
        }
    }

    public void UpdateCurrentSplitIdle(string splitId, bool idle)
    {
        InternalSourceSplitMetricGroup splitMetricGroup = GetOrCreateSplitMetricGroup(splitId);
        if (idle == _currentlyIdleSplits.Contains(splitId))
        {
            return;
        }

        if (idle)
        {
            Log.LogInformation("[{SplitId}] Marking split idle", splitId);
            _currentlyIdleSplits.Add(splitId);
            splitMetricGroup.MarkIdle();
        }
        else
        {
            Log.LogInformation("[{SplitId}] Marking split not idle", splitId);
            _currentlyIdleSplits.Remove(splitId);
            splitMetricGroup.MarkNotIdle();
            // Since we skipped alignment check for this split while it was idle:
            MaybePauseSplit(splitId);
        }
    }

    public void SplitFinished(string splitId)
    {
        GetOrCreateSplitMetricGroup(splitId).OnSplitFinished();
        _splitMetricGroups.Remove(splitId);
        _sampledSplitWatermarks.Remove(splitId);
        _currentlyIdleSplits.Remove(splitId);
        // PORT NOTE: Java forgets this. If the source gets the split again, it takes it for paused.
        _currentlyPausedSplits.Remove(splitId);
    }

    /// <summary>
    /// Finds the splits that are beyond the current max watermark and pauses them. At the same time, splits
    /// that have been paused and where the global watermark caught up are resumed.
    ///
    /// <para>Note: This takes effect only if there are multiple splits, otherwise it does nothing.</para>
    /// </summary>
    private void CheckSplitWatermarkAlignment()
    {
        var splitsToPause = new List<string>();
        var splitsToResume = new List<string>();
        foreach ((string splitId, WatermarkSampler splitWatermarks) in _sampledSplitWatermarks)
        {
            if (_currentlyIdleSplits.Contains(splitId))
            {
                continue;
            }

            bool isPaused = _currentlyPausedSplits.Contains(splitId);
            if (splitWatermarks.OldestSample > _currentMaxDesiredWatermark)
            {
                if (!isPaused)
                {
                    splitsToPause.Add(splitId);
                }
            }
            else if (isPaused)
            {
                splitsToResume.Add(splitId);
            }
        }

        if (splitsToPause.Count > 0 || splitsToResume.Count > 0)
        {
            PauseOrResumeSplits(splitsToPause, splitsToResume);
            _currentlyPausedSplits.UnionWith(splitsToPause);
            _currentlyPausedSplits.ExceptWith(splitsToResume);
        }
    }

    private void PauseOrResumeSplits(ICollection<string> splitsToPause, ICollection<string> splitsToResume)
    {
        try
        {
            Log.LogInformation(
                "pauseOrResumeSplits [splitsToPause={SplitsToPause}][splitsToResume={SplitsToResume}]"
                    + "[idleSplits={IdleSplits}][currentMaxDesiredWatermark={CurrentMaxDesiredWatermark}]"
                    + "[latestWatermark={LatestWatermark}][oldestWatermark={OldestWatermark}]",
                splitsToPause,
                splitsToResume,
                _currentlyIdleSplits,
                _currentMaxDesiredWatermark,
                _sampledLatestWatermark.Latest,
                _sampledLatestWatermark.OldestSample);
            _sourceReader!.PauseOrResumeSplits(splitsToPause, splitsToResume);
            _eventTimeLogic!.PauseOrResumeSplits(splitsToPause, splitsToResume);
            foreach (string splitId in splitsToResume)
            {
                GetOrCreateSplitMetricGroup(splitId).MarkNotPaused();
            }
            foreach (string splitId in splitsToPause)
            {
                GetOrCreateSplitMetricGroup(splitId).MarkPaused();
            }
        }
        catch (NotSupportedException) when (_allowUnalignedSourceSplits)
        {
            // the user accepts that the splits aren't aligned
        }
    }

    private void CheckWatermarkAlignment()
    {
        if (_operatingMode == OperatingMode.Reading)
        {
            CheckState(_alignment.Task.IsCompleted);
            if (ShouldWaitForAlignment)
            {
                SetOperatingMode(OperatingMode.WaitingForAlignment);
                _alignment = new TaskCompletionSource();
                _mainInputActivityClock!.Pause();
            }
        }
        else if (_operatingMode == OperatingMode.WaitingForAlignment)
        {
            CheckState(!_alignment.Task.IsCompleted);
            if (!ShouldWaitForAlignment)
            {
                SetOperatingMode(OperatingMode.Reading);
                FutureUtils.Complete(_alignment);
                _mainInputActivityClock!.UnPause();
            }
        }
    }

    private bool ShouldWaitForAlignment => _currentMaxDesiredWatermark < _sampledLatestWatermark.OldestSample;

    private static void CheckState(bool condition)
    {
        if (!condition)
        {
            throw new InvalidOperationException("The state of the watermark alignment is inconsistent.");
        }
    }

    internal override bool IsExternallyInduced =>
        _sourceReader is IExternallyInducedSourceReader<TOut, TSplit>;

    internal override long? ShouldTriggerCheckpoint() =>
        ((IExternallyInducedSourceReader<TOut, TSplit>)_sourceReader!).ShouldTriggerCheckpoint();

    // --------------- methods for unit tests ------------

    [VisibleForTesting]
    public ISourceReader<TOut, TSplit>? SourceReader => _sourceReader;

    [VisibleForTesting]
    internal IListState<TSplit>? ReaderState => _readerState;

    private void SetOperatingMode(OperatingMode newMode)
    {
        long now = Environment.TickCount64;
        Log.LogInformation(
            "Switch mode from {OldMode} to {NewMode} after {Duration} ms, "
                + "currentMaxDesiredWatermark={CurrentMaxDesiredWatermark}, "
                + "latestWatermark={LatestWatermark}, oldestWatermark={OldestWatermark}",
            _operatingMode,
            newMode,
            now - _operatingModeChangeTs,
            _currentMaxDesiredWatermark,
            _sampledLatestWatermark.Latest,
            _sampledLatestWatermark.OldestSample);
        _operatingMode = newMode;
        _operatingModeChangeTs = now;
    }

    /// <summary>Combines the futures for which the source waits with the request to stop.</summary>
    private sealed class SourceOperatorAvailabilityHelper
    {
        private readonly TaskCompletionSource _forcedStop = new();

        private readonly MultipleFuturesAvailabilityHelper _availabilityHelper = new(2);

        /// <summary>The last future for which the source had to wait.</summary>
        private Task? _future;

        /// <summary>Is completed as soon as <see cref="_future"/> is completed or has failed.</summary>
        private Task? _futureEnded;

        public SourceOperatorAvailabilityHelper() => _availabilityHelper.AnyOf(0, _forcedStop.Task);

        /// <summary>
        /// Waits for a future.
        ///
        /// <para>PORT NOTE: if the future of a reader fails, the task fails with its exception. In Java, the
        /// whole TaskManager process ends in this case, or, if the future has already failed before, the task
        /// asks the reader for records again and again.</para>
        /// </summary>
        /// <returns>a future that is completed when the given one has ended, or when the source has to
        /// stop</returns>
        public Task Update(Task future)
        {
            if (future.IsCompleted)
            {
                future.GetAwaiter().GetResult();
                return IAvailabilityProvider.Available;
            }

            if (_future != future)
            {
                _future = future;
                _futureEnded = FutureUtils.WhenComplete(future, static _ => { });
            }
            _availabilityHelper.ResetToUnavailable();
            _availabilityHelper.AnyOf(0, _forcedStop.Task);
            _availabilityHelper.AnyOf(1, _futureEnded!);
            return _availabilityHelper.GetAvailableFuture();
        }

        public void ForceStop() => FutureUtils.Complete(_forcedStop);
    }

    /// <summary>What the operator offers to its reader.</summary>
    private sealed class SourceReaderContext(SourceOperator<TOut, TSplit> sourceOperator)
        : RichSourceReaderContext
    {
        public override ISourceReaderMetricGroup GetMetricGroup() => sourceOperator._sourceMetricGroup;

        public override Configuration GetConfiguration() => sourceOperator._configuration;

        public override string LocalHostName => sourceOperator._localHostname;

        public override int IndexOfSubtask => RuntimeContext.GetTaskInfo().IndexOfThisSubtask;

        public override void SendSplitRequest() =>
            sourceOperator._operatorEventGateway.SendEventToCoordinator(new RequestSplitEvent(LocalHostName));

        public override void SendSourceEventToCoordinator(ISourceEvent sourceEvent) =>
            sourceOperator._operatorEventGateway.SendEventToCoordinator(new SourceEventWrapper(sourceEvent));

        public override int CurrentParallelism => RuntimeContext.GetTaskInfo().NumberOfParallelSubtasks;

        public override void EmitWatermark(IWatermark watermark) =>
            throw new NotSupportedException(
                $"The source can't emit the watermark {watermark.Identifier}, because declared watermarks "
                    + "are not supported yet.");
    }
}
