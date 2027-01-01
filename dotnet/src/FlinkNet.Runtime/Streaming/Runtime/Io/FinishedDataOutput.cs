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
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Streaming.Runtime.Io;

/// <summary>An empty <see cref="IDataOutput{T}"/> which is used by <see cref="StreamOneInputProcessor{TIn}"/>
/// once an <see cref="DataInputStatus.EndOfData"/> is received.</summary>
public class FinishedDataOutput<TIn> : IDataOutput<TIn>
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(FinishedDataOutput<>));

    public void EmitRecord(StreamRecord<TIn> streamRecord) =>
        Log.LogDebug("Unexpected record after finish() received.");

    public void EmitWatermark(Watermark watermark) =>
        Log.LogDebug("Unexpected watermark after finish() received.");

    public void EmitWatermarkStatus(WatermarkStatus watermarkStatus) =>
        Log.LogDebug("Unexpected watermark status after finish() received.");

    public void EmitLatencyMarker(LatencyMarker latencyMarker) =>
        Log.LogDebug("Unexpected latency marker after finish() received.");

    public void EmitRecordAttributes(RecordAttributes recordAttributes) =>
        Log.LogDebug("Unexpected recordAttributes after finish() received.");

    public void EmitWatermark(WatermarkEvent watermark) =>
        Log.LogDebug("Unexpected watermark {Watermark} after finish() received.", watermark);
}
