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

namespace FlinkNet.Streaming.Runtime.Io;

/// <summary>
/// Basic data output interface used in emitting the next element from data input. This is the part that does
/// not depend on the type of the records.
///
/// <para>PORT NOTE: stands in for Java's <c>PushingAsyncDataInput.DataOutput&lt;?&gt;</c>.</para>
/// </summary>
[Internal]
public interface IDataOutput
{
    void EmitWatermark(Watermark watermark);

    void EmitWatermarkStatus(WatermarkStatus watermarkStatus);

    void EmitLatencyMarker(LatencyMarker latencyMarker);

    void EmitRecordAttributes(RecordAttributes recordAttributes);

    void EmitWatermark(WatermarkEvent watermark);
}

/// <summary>Basic data output interface used in emitting the next element from data input.</summary>
/// <typeparam name="T">The type encapsulated with the stream record.</typeparam>
[Internal]
public interface IDataOutput<T> : IDataOutput
{
    void EmitRecord(StreamRecord<T> streamRecord);
}
