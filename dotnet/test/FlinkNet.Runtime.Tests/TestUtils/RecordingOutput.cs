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

using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Util;
using Xunit;
using LongWatermark = FlinkNet.Api.Common.Watermarks.LongWatermark;

namespace FlinkNet.Tests.TestUtils;

/// <summary>Keeps everything that is sent to it.</summary>
/// <typeparam name="T">The type of the elements.</typeparam>
public sealed class RecordingOutput<T> : IOutput<StreamRecord<T>>
{
    /// <summary>The elements in the order in which they were sent.</summary>
    public List<object> Elements { get; } = [];

    public bool IsClosed { get; private set; }

    public void Collect(StreamRecord<T> record) => Elements.Add(record.Copy(record.Value));

    public void Collect<TSide>(OutputTag<TSide> outputTag, StreamRecord<TSide> record) =>
        Elements.Add((outputTag, record));

    public void EmitWatermark(Watermark mark) => Elements.Add(mark);

    public void EmitWatermark(WatermarkEvent watermark) => Elements.Add(watermark);

    public void EmitWatermarkStatus(WatermarkStatus watermarkStatus) => Elements.Add(watermarkStatus);

    public void EmitLatencyMarker(LatencyMarker latencyMarker) => Elements.Add(latencyMarker);

    public void EmitRecordAttributes(RecordAttributes recordAttributes) => Elements.Add(recordAttributes);

    public void Close() => IsClosed = true;

    /// <summary>Checks that an output that wraps this one forwards what is neither a record nor a
    /// watermark.</summary>
    public void AssertForwardsOtherElements(IOutput wrapper, Action close)
    {
        var sideOutput = new OutputTag<string>("side");
        var sideRecord = new StreamRecord<string>("a", 1);
        var generalizedWatermark = new WatermarkEvent(new LongWatermark(2, "id"), false);
        var latencyMarker = new LatencyMarker(3, new OperatorID(), 0);
        RecordAttributes recordAttributes = new RecordAttributesBuilder([]).SetBacklog(true).Build();
        Elements.Clear();

        wrapper.Collect(sideOutput, sideRecord);
        wrapper.EmitWatermark(generalizedWatermark);
        wrapper.EmitWatermarkStatus(WatermarkStatus.Idle);
        wrapper.EmitLatencyMarker(latencyMarker);
        wrapper.EmitRecordAttributes(recordAttributes);
        Assert.False(IsClosed);
        close();

        Assert.Equal(
            [
                (sideOutput, sideRecord),
                generalizedWatermark,
                WatermarkStatus.Idle,
                latencyMarker,
                recordAttributes,
            ],
            Elements);
        Assert.True(IsClosed);
    }
}
