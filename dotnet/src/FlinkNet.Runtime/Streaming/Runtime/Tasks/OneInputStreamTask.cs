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
using FlinkNet.Metrics;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Streaming.Api.Graph;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Streaming.Runtime.Io.Checkpointing;
using FlinkNet.Streaming.Runtime.Metrics;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;

namespace FlinkNet.Streaming.Runtime.Tasks;

/// <summary>
/// A <see cref="StreamTask"/> for executing a <see cref="IOneInputStreamOperator{TIn,TOut}"/>.
///
/// <para>PORT NOTE: the input can't be sorted yet, which Flink does for batch jobs.</para>
/// </summary>
/// <typeparam name="TIn">The type of the records that the task reads.</typeparam>
/// <typeparam name="TOut">The type of the records of the main operator.</typeparam>
[Internal]
public class OneInputStreamTask<TIn, TOut> : StreamTask<TOut, IOneInputStreamOperator<TIn, TOut>>
{
    private readonly WatermarkGauge _inputWatermarkGauge = new();

    private CheckpointBarrierHandler? _checkpointBarrierHandler;

    /// <summary>
    /// Constructor for initialization, possibly with initial state (recovery / savepoint / etc).
    /// </summary>
    /// <param name="environment">The task environment for this task.</param>
    public OneInputStreamTask(IEnvironment environment)
        : base(environment)
    {
    }

    /// <summary>
    /// Constructor for initialization, possibly with initial state (recovery / savepoint / etc).
    /// </summary>
    /// <param name="environment">The task environment for this task.</param>
    /// <param name="timeProvider">Optionally, a specific time provider to use. By default, the
    /// <see cref="SystemProcessingTimeService"/> will be used.</param>
    [VisibleForTesting]
    public OneInputStreamTask(IEnvironment environment, ITimerService? timeProvider)
        : base(environment, timeProvider)
    {
    }

    protected override CheckpointBarrierHandler? CheckpointBarrierHandler => _checkpointBarrierHandler;

    protected override void Init()
    {
        IOneInputStreamOperator<TIn, TOut> mainOperator = MainOperator!;
        if (Configuration.NumberOfNetworkInputs > 0)
        {
            if (StreamConfig.RequiresSorting(Configuration.GetInputs()[0]))
            {
                throw new NotSupportedException("The input of a task can't be sorted yet.");
            }

            CheckpointedInputGate inputGate = CreateCheckpointedInputGate();
            ICounter numRecordsIn = SetupNumRecordsInCounter(mainOperator);
            Environment.MetricGroup.IOMetricGroup.ReuseRecordsInputCounter(numRecordsIn);

            var input = new StreamTaskNetworkInput<TIn>(
                inputGate,
                Configuration.GetTypeSerializerIn<TIn>(0),
                Environment.TaskManagerInfo.TmpDirectories,
                new StatusWatermarkValve(inputGate),
                inputIndex: 0,
                CanEmitBatchOfRecords);
            var output = new StreamTaskNetworkOutput(
                OperatorChain!.GetFinishedOnRestoreInputOrDefault(mainOperator),
                _inputWatermarkGauge,
                numRecordsIn);
            InputProcessor = new StreamOneInputProcessor<TIn>(input, output, OperatorChain);
        }

        mainOperator.MetricGroup.Gauge(MetricNames.IoCurrentInputWatermark, _inputWatermarkGauge);
        // wrap watermark gauge since registered metrics must be unique
        Environment.MetricGroup.Gauge(
            MetricNames.IoCurrentInputWatermark, new FuncGauge<long>(_inputWatermarkGauge.GetValue));
    }

    private CheckpointedInputGate CreateCheckpointedInputGate()
    {
        _checkpointBarrierHandler = InputProcessorUtil.CreateCheckpointBarrierHandler(
            this,
            JobConfiguration,
            Configuration,
            CheckpointCoordinator,
            TaskNameWithSubtaskAndId,
            [Environment.AllInputGates],
            MainMailboxExecutor,
            SystemTimerService);

        return InputProcessorUtil.CreateCheckpointedMultipleInputGate(
            MainMailboxExecutor,
            [Environment.AllInputGates],
            Environment.MetricGroup.IOMetricGroup,
            _checkpointBarrierHandler,
            Configuration).Single();
    }

    /// <summary>The network data output implementation used for processing stream elements from
    /// <see cref="StreamTaskNetworkInput{T}"/> in one input processor.</summary>
    private sealed class StreamTaskNetworkOutput(
        IInput<TIn> streamOperator, WatermarkGauge watermarkGauge, ICounter numRecordsIn) : IDataOutput<TIn>
    {
        private readonly Action<StreamRecord<TIn>> _recordProcessor =
            RecordProcessorUtils.GetRecordProcessor(streamOperator);

        public void EmitRecord(StreamRecord<TIn> streamRecord)
        {
            numRecordsIn.Inc();
            _recordProcessor(streamRecord);
        }

        public void EmitWatermark(Watermark watermark)
        {
            watermarkGauge.SetCurrentWatermark(watermark.Timestamp);
            streamOperator.ProcessWatermark(watermark);
        }

        public void EmitWatermarkStatus(WatermarkStatus watermarkStatus) =>
            streamOperator.ProcessWatermarkStatus(watermarkStatus);

        public void EmitLatencyMarker(LatencyMarker latencyMarker) =>
            streamOperator.ProcessLatencyMarker(latencyMarker);

        public void EmitRecordAttributes(RecordAttributes recordAttributes) =>
            streamOperator.ProcessRecordAttributes(recordAttributes);

        public void EmitWatermark(WatermarkEvent watermark) => streamOperator.ProcessWatermark(watermark);
    }
}
