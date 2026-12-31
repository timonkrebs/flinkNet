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
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Streaming.Api.Graph;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Streaming.Runtime.Io.Checkpointing;
using FlinkNet.Streaming.Runtime.Metrics;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Runtime.Tasks;

/// <summary>
/// A <see cref="StreamTask"/> for executing a <see cref="ITwoInputStreamOperator{TIn1,TIn2,TOut}"/> and
/// supporting the operator to select input for reading.
///
/// <para>PORT NOTE: also contains Java's <c>AbstractTwoInputStreamTask</c>, which no other class derives
/// from.</para>
/// </summary>
/// <typeparam name="TIn1">The type of the records of the first input.</typeparam>
/// <typeparam name="TIn2">The type of the records of the second input.</typeparam>
/// <typeparam name="TOut">The type of the records of the main operator.</typeparam>
/// <param name="environment">The task environment for this task.</param>
[Internal]
public class TwoInputStreamTask<TIn1, TIn2, TOut>(IEnvironment environment)
    : StreamTask<TOut, ITwoInputStreamOperator<TIn1, TIn2, TOut>>(environment)
{
    private readonly WatermarkGauge _input1WatermarkGauge = new();

    private readonly WatermarkGauge _input2WatermarkGauge = new();

    private CheckpointBarrierHandler? _checkpointBarrierHandler;

    protected override CheckpointBarrierHandler? CheckpointBarrierHandler => _checkpointBarrierHandler;

    /// <summary>This is needed for <see cref="StreamMultipleInputProcessor.ProcessInput"/> to preserve the
    /// existing behavior of choosing an input every time a record is emitted. This behavior is good for
    /// fairness between input consumption. But it can reduce throughput due to added control flow cost on the
    /// per-record code path.</summary>
    public override Func<bool> CanEmitBatchOfRecords => () => false;

    protected override void Init()
    {
        var inputGates1 = new List<IndexedInputGate>();
        var inputGates2 = new List<IndexedInputGate>();
        IReadOnlyList<StreamEdge> inEdges = Configuration.GetInPhysicalEdges();
        int numberOfInputs = Configuration.NumberOfNetworkInputs;
        for (int i = 0; i < numberOfInputs; i++)
        {
            int inputType = inEdges[i].TypeNumber;
            List<IndexedInputGate> inputGates = inputType switch
            {
                1 => inputGates1,
                2 => inputGates2,
                _ => throw new FlinkRuntimeException($"Invalid input type number: {inputType}"),
            };
            inputGates.Add(Environment.AllInputGates[i]);
        }

        ITwoInputStreamOperator<TIn1, TIn2, TOut> mainOperator = MainOperator!;
        InputProcessor = StreamTwoInputProcessorFactory.Create(
            CreateCheckpointedInputGates(inputGates1, inputGates2),
            Environment.TaskManagerInfo.TmpDirectories,
            Environment.MetricGroup.IOMetricGroup,
            mainOperator,
            _input1WatermarkGauge,
            _input2WatermarkGauge,
            OperatorChain!,
            Configuration,
            SetupNumRecordsInCounter(mainOperator),
            CanEmitBatchOfRecords);

        var minInputWatermarkGauge = new MinWatermarkGauge(_input1WatermarkGauge, _input2WatermarkGauge);
        mainOperator.MetricGroup.Gauge(MetricNames.IoCurrentInputWatermark, minInputWatermarkGauge);
        // wrap watermark gauge since registered metrics must be unique
        Environment.MetricGroup.Gauge(
            MetricNames.IoCurrentInputWatermark, new FuncGauge<long>(minInputWatermarkGauge.GetValue));
    }

    private CheckpointedInputGate[] CreateCheckpointedInputGates(
        params IReadOnlyList<IndexedInputGate>[] inputGates)
    {
        _checkpointBarrierHandler = InputProcessorUtil.CreateCheckpointBarrierHandler(
            this,
            JobConfiguration,
            Configuration,
            CheckpointCoordinator,
            TaskNameWithSubtaskAndId,
            inputGates,
            MainMailboxExecutor,
            SystemTimerService);

        return InputProcessorUtil.CreateCheckpointedMultipleInputGate(
            MainMailboxExecutor,
            inputGates,
            Environment.MetricGroup.IOMetricGroup,
            _checkpointBarrierHandler,
            Configuration);
    }
}
