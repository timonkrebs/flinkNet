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

using FlinkNet.Metrics;
using FlinkNet.Runtime.Event;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Streaming.Runtime.Metrics;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Runtime.Tasks;

/// <summary>A fake main operator output that skips all the following operators for finished on restored
/// tasks.</summary>
/// <param name="streamOutputs">The outputs of the task.</param>
/// <typeparam name="TOut">The type of the elements that can be emitted.</typeparam>
public class FinishedOnRestoreMainOperatorOutput<TOut>(IReadOnlyList<RecordWriterOutput> streamOutputs)
    : IWatermarkGaugeExposingOutput<TOut>
{
    private readonly WatermarkGauge _watermarkGauge = new();

    public IGauge<long> WatermarkGauge => _watermarkGauge;

    public void Collect(TOut record) => throw UnexpectedElement(record);

    public void EmitWatermark(Watermark mark)
    {
        _watermarkGauge.SetCurrentWatermark(mark.Timestamp);
        foreach (RecordWriterOutput streamOutput in streamOutputs)
        {
            streamOutput.EmitWatermark(mark);
        }
    }

    public void EmitWatermarkStatus(WatermarkStatus watermarkStatus) =>
        throw UnexpectedElement(watermarkStatus);

    public void Collect<TSide>(OutputTag<TSide> outputTag, StreamRecord<TSide> record) =>
        throw UnexpectedElement(record);

    public void EmitLatencyMarker(LatencyMarker latencyMarker) => throw UnexpectedElement(latencyMarker);

    public void EmitRecordAttributes(RecordAttributes recordAttributes)
    {
        foreach (RecordWriterOutput streamOutput in streamOutputs)
        {
            streamOutput.EmitRecordAttributes(recordAttributes);
        }
    }

    public void EmitWatermark(WatermarkEvent watermark)
    {
        foreach (RecordWriterOutput streamOutput in streamOutputs)
        {
            streamOutput.EmitWatermark(watermark);
        }
    }

    public void Close()
    {
    }

    private static InvalidOperationException UnexpectedElement(object? element) =>
        new($"We should not emit any elements [{element}] if finished on restore");
}
