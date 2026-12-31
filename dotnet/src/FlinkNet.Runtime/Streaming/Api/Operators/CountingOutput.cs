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
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>Wrapping <see cref="IOutput{T}"/> that updates metrics on the number of emitted
/// elements.</summary>
/// <param name="output">The output that gets the elements.</param>
/// <param name="numRecordsOut">Counts the elements.</param>
/// <typeparam name="TOut">The type of the elements that can be emitted.</typeparam>
public class CountingOutput<TOut>(
    IWatermarkGaugeExposingOutput<StreamRecord<TOut>> output, ICounter numRecordsOut)
    : IWatermarkGaugeExposingOutput<StreamRecord<TOut>>
{
    public IGauge<long> WatermarkGauge => output.WatermarkGauge;

    public void EmitWatermark(Watermark mark) => output.EmitWatermark(mark);

    public void EmitWatermarkStatus(WatermarkStatus watermarkStatus) =>
        output.EmitWatermarkStatus(watermarkStatus);

    public void EmitLatencyMarker(LatencyMarker latencyMarker) => output.EmitLatencyMarker(latencyMarker);

    public void Collect(StreamRecord<TOut> record)
    {
        numRecordsOut.Inc();
        output.Collect(record);
    }

    public void Collect<TSide>(OutputTag<TSide> outputTag, StreamRecord<TSide> record)
    {
        numRecordsOut.Inc();
        output.Collect(outputTag, record);
    }

    public void Close() => output.Close();

    public void EmitRecordAttributes(RecordAttributes recordAttributes) =>
        output.EmitRecordAttributes(recordAttributes);

    public void EmitWatermark(WatermarkEvent watermark) => output.EmitWatermark(watermark);
}
