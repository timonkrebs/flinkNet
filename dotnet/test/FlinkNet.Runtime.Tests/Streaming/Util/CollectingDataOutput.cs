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
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;

namespace FlinkNet.Tests.Streaming.Util;

/// <summary>A test utility implementation of <see cref="IDataOutput{T}"/> that collects all
/// events.</summary>
/// <typeparam name="T">The type of the records.</typeparam>
public sealed class CollectingDataOutput<T> : IDataOutput<T>
{
    public List<object> Events { get; } = [];

    /// <summary>The values of the records.</summary>
    public IEnumerable<T> Values => Events.OfType<StreamRecord<T>>().Select(record => record.Value);

    // Bypass issues with object re-use disabled by copying the record
    public void EmitRecord(StreamRecord<T> streamRecord) => Events.Add(streamRecord.Copy(streamRecord.Value));

    public void EmitWatermark(Watermark watermark) => Events.Add(watermark);

    public void EmitWatermarkStatus(WatermarkStatus watermarkStatus) => Events.Add(watermarkStatus);

    public void EmitLatencyMarker(LatencyMarker latencyMarker) => Events.Add(latencyMarker);

    public void EmitRecordAttributes(RecordAttributes recordAttributes) => Events.Add(recordAttributes);

    public void EmitWatermark(WatermarkEvent watermark) => Events.Add(watermark);
}
