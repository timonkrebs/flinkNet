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
using FlinkNet.Runtime.Event;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>
/// Wrapper around an <see cref="IOutput{T}"/> for user functions that expect a <see cref="ICollector{T}"/>.
/// Before giving the <see cref="TimestampedCollector{T}"/> to a user function you must set the timestamp that
/// should be attached to emitted elements. Most operators would set the timestamp of the incoming
/// <see cref="StreamRecord"/> here.
/// </summary>
/// <param name="output">Where the elements are sent.</param>
/// <typeparam name="T">The type of the elements that can be emitted.</typeparam>
[Internal]
public sealed class TimestampedCollector<T>(IOutput<StreamRecord<T>> output) : IOutput<T>
{
    private readonly StreamRecord<T> _reuse = new(default!);

    public void Collect(T record) => output.Collect(_reuse.Replace(record));

    public void SetTimestamp(StreamRecord timestampBase)
    {
        if (timestampBase.HasTimestamp)
        {
            _reuse.SetTimestamp(timestampBase.Timestamp);
        }
        else
        {
            _reuse.EraseTimestamp();
        }
    }

    public void SetAbsoluteTimestamp(long timestamp) => _reuse.SetTimestamp(timestamp);

    public void EraseTimestamp() => _reuse.EraseTimestamp();

    public void Close() => output.Close();

    public void EmitWatermark(Watermark mark) => output.EmitWatermark(mark);

    public void EmitWatermarkStatus(WatermarkStatus watermarkStatus) =>
        output.EmitWatermarkStatus(watermarkStatus);

    public void Collect<TSide>(OutputTag<TSide> outputTag, StreamRecord<TSide> record) =>
        output.Collect(outputTag, record);

    public void EmitLatencyMarker(LatencyMarker latencyMarker) => output.EmitLatencyMarker(latencyMarker);

    public void EmitRecordAttributes(RecordAttributes recordAttributes) =>
        output.EmitRecordAttributes(recordAttributes);

    public void EmitWatermark(WatermarkEvent watermark) => output.EmitWatermark(watermark);
}
