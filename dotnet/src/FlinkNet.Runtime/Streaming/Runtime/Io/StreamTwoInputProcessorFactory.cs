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

using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Metrics;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Streaming.Api.Graph;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.Io.Checkpointing;
using FlinkNet.Streaming.Runtime.Metrics;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;

namespace FlinkNet.Streaming.Runtime.Io;

/// <summary>
/// A factory to create <see cref="StreamMultipleInputProcessor"/> for two input case.
///
/// <para>PORT NOTE: the inputs that batch jobs sort by their key follow later.</para>
/// </summary>
public static class StreamTwoInputProcessorFactory
{
    /// <param name="checkpointedInputGates">One gate for each input.</param>
    /// <param name="tmpDirectories">The directories for records that are too large for the memory.</param>
    /// <param name="taskIOMetricGroup">The metrics of the task.</param>
    /// <param name="streamOperator">Processes the records.</param>
    /// <param name="input1WatermarkGauge">Shows the watermark of the first input.</param>
    /// <param name="input2WatermarkGauge">Shows the watermark of the second input.</param>
    /// <param name="operatorChain">The operators of the task.</param>
    /// <param name="streamConfig">The configuration of the task.</param>
    /// <param name="numRecordsIn">Counts the records of both inputs.</param>
    /// <param name="canEmitBatchOfRecords">Whether to go on with the next record right away, before the task
    /// looks for other work.</param>
    /// <exception cref="NotSupportedException">If one of the inputs has to be sorted.</exception>
    public static StreamMultipleInputProcessor Create<TIn1, TIn2, TOut>(
        CheckpointedInputGate[] checkpointedInputGates,
        IReadOnlyList<string> tmpDirectories,
        TaskIOMetricGroup taskIOMetricGroup,
        ITwoInputStreamOperator<TIn1, TIn2, TOut> streamOperator,
        WatermarkGauge input1WatermarkGauge,
        WatermarkGauge input2WatermarkGauge,
        OperatorChain operatorChain,
        StreamConfig streamConfig,
        ICounter numRecordsIn,
        Func<bool> canEmitBatchOfRecords)
    {
        ArgumentNullException.ThrowIfNull(operatorChain);

        taskIOMetricGroup.ReuseRecordsInputCounter(numRecordsIn);
        if (streamConfig.GetInputs().Any(StreamConfig.RequiresSorting))
        {
            throw new NotSupportedException("The inputs of a task can't be sorted yet.");
        }

        FinishedOnRestoreWatermarkBypass? watermarkBypass = operatorChain.IsTaskDeployedAsFinished
            ? new FinishedOnRestoreWatermarkBypass(operatorChain.StreamOutputs)
            : null;

        return new StreamMultipleInputProcessor(
            new MultipleInputSelectionHandler(streamOperator as IInputSelectable, inputCount: 2),
            [
                CreateProcessor(
                    streamConfig.GetTypeSerializerIn<TIn1>(0),
                    inputIndex: 0,
                    new StreamTaskNetworkOutput1<TIn1, TIn2, TOut>(
                        streamOperator, input1WatermarkGauge, numRecordsIn, watermarkBypass)),
                CreateProcessor(
                    streamConfig.GetTypeSerializerIn<TIn2>(1),
                    inputIndex: 1,
                    new StreamTaskNetworkOutput2<TIn1, TIn2, TOut>(
                        streamOperator, input2WatermarkGauge, numRecordsIn, watermarkBypass)),
            ]);

        StreamOneInputProcessor<TIn> CreateProcessor<TIn>(
            TypeSerializer<TIn> serializer, int inputIndex, IDataOutput<TIn> output)
        {
            CheckpointedInputGate inputGate = checkpointedInputGates[inputIndex];
            var input = new StreamTaskNetworkInput<TIn>(
                inputGate,
                serializer,
                tmpDirectories,
                new StatusWatermarkValve(inputGate),
                inputIndex,
                canEmitBatchOfRecords);
            return new StreamOneInputProcessor<TIn>(input, output, operatorChain);
        }
    }

    /// <summary>The network data output implementation used for processing stream elements from the first
    /// input of an operator.</summary>
    private sealed class StreamTaskNetworkOutput1<TIn1, TIn2, TOut>(
        ITwoInputStreamOperator<TIn1, TIn2, TOut> streamOperator,
        WatermarkGauge inputWatermarkGauge,
        ICounter numRecordsIn,
        FinishedOnRestoreWatermarkBypass? watermarkBypass) : IDataOutput<TIn1>
    {
        private readonly Action<StreamRecord<TIn1>> _recordConsumer =
            RecordProcessorUtils.GetRecordProcessor1(streamOperator);

        public void EmitRecord(StreamRecord<TIn1> streamRecord)
        {
            numRecordsIn.Inc();
            _recordConsumer(streamRecord);
        }

        public void EmitWatermark(Watermark watermark)
        {
            inputWatermarkGauge.SetCurrentWatermark(watermark.Timestamp);
            if (watermarkBypass is null)
            {
                streamOperator.ProcessWatermark1(watermark);
            }
            else
            {
                watermarkBypass.ProcessWatermark1(watermark);
            }
        }

        public void EmitWatermarkStatus(WatermarkStatus watermarkStatus) =>
            streamOperator.ProcessWatermarkStatus1(watermarkStatus);

        public void EmitLatencyMarker(LatencyMarker latencyMarker) =>
            streamOperator.ProcessLatencyMarker1(latencyMarker);

        public void EmitRecordAttributes(RecordAttributes recordAttributes) =>
            streamOperator.ProcessRecordAttributes1(recordAttributes);

        public void EmitWatermark(WatermarkEvent watermark) => streamOperator.ProcessWatermark1(watermark);
    }

    /// <summary>The network data output implementation used for processing stream elements from the second
    /// input of an operator.</summary>
    private sealed class StreamTaskNetworkOutput2<TIn1, TIn2, TOut>(
        ITwoInputStreamOperator<TIn1, TIn2, TOut> streamOperator,
        WatermarkGauge inputWatermarkGauge,
        ICounter numRecordsIn,
        FinishedOnRestoreWatermarkBypass? watermarkBypass) : IDataOutput<TIn2>
    {
        private readonly Action<StreamRecord<TIn2>> _recordConsumer =
            RecordProcessorUtils.GetRecordProcessor2(streamOperator);

        public void EmitRecord(StreamRecord<TIn2> streamRecord)
        {
            numRecordsIn.Inc();
            _recordConsumer(streamRecord);
        }

        public void EmitWatermark(Watermark watermark)
        {
            inputWatermarkGauge.SetCurrentWatermark(watermark.Timestamp);
            if (watermarkBypass is null)
            {
                streamOperator.ProcessWatermark2(watermark);
            }
            else
            {
                watermarkBypass.ProcessWatermark2(watermark);
            }
        }

        public void EmitWatermarkStatus(WatermarkStatus watermarkStatus) =>
            streamOperator.ProcessWatermarkStatus2(watermarkStatus);

        public void EmitLatencyMarker(LatencyMarker latencyMarker) =>
            streamOperator.ProcessLatencyMarker2(latencyMarker);

        public void EmitRecordAttributes(RecordAttributes recordAttributes) =>
            streamOperator.ProcessRecordAttributes2(recordAttributes);

        public void EmitWatermark(WatermarkEvent watermark) => streamOperator.ProcessWatermark2(watermark);
    }

    /// <summary>Forwards the watermark to the next tasks if the operators were already finished in the
    /// checkpoint that has been restored.</summary>
    private sealed class FinishedOnRestoreWatermarkBypass(IReadOnlyList<RecordWriterOutput> streamOutputs)
    {
        private bool _receivedFirstMaxWatermark;

        private bool _receivedSecondMaxWatermark;

        public void ProcessWatermark1(Watermark watermark)
        {
            _receivedFirstMaxWatermark = true;
            CheckAndForward(watermark);
        }

        public void ProcessWatermark2(Watermark watermark)
        {
            _receivedSecondMaxWatermark = true;
            CheckAndForward(watermark);
        }

        private void CheckAndForward(Watermark watermark)
        {
            if (watermark.Timestamp != Watermark.MaxWatermark.Timestamp)
            {
                throw new InvalidOperationException(
                    $"We should not receive any watermarks [{watermark}] other than the MAX_WATERMARK if "
                        + "finished on restore");
            }

            if (_receivedFirstMaxWatermark && _receivedSecondMaxWatermark)
            {
                foreach (RecordWriterOutput streamOutput in streamOutputs)
                {
                    streamOutput.EmitWatermark(watermark);
                }
            }
        }
    }
}
