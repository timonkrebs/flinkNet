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
/// The part of an <see cref="IOutput{T}"/> that does not depend on the type of the elements.
///
/// <para>PORT NOTE: stands in for Java's <c>Output&lt;?&gt;</c>.</para>
/// </summary>
[PublicEvolving]
public interface IOutput
{
    /// <summary>
    /// Emits a <see cref="Watermark"/> from an operator. This watermark is broadcast to all downstream
    /// operators.
    ///
    /// <para>A watermark specifies that no element with a timestamp lower or equal to the watermark timestamp
    /// will be emitted in the future.</para>
    /// </summary>
    void EmitWatermark(Watermark mark);

    void EmitWatermarkStatus(WatermarkStatus watermarkStatus);

    /// <summary>Emits a record to the side output identified by the given
    /// <see cref="OutputTag{T}"/>.</summary>
    /// <param name="outputTag">The side output.</param>
    /// <param name="record">The record to collect.</param>
    void Collect<TSide>(OutputTag<TSide> outputTag, StreamRecord<TSide> record);

    void EmitLatencyMarker(LatencyMarker latencyMarker);

    /// <summary>Emits a <see cref="RecordAttributes"/> from an operator. This element is broadcast to all
    /// downstream operators.</summary>
    [Experimental]
    void EmitRecordAttributes(RecordAttributes recordAttributes);

    /// <summary>Emits a <see cref="FlinkNet.Api.Common.Watermarks.IWatermark"/> from an operator, wrapped in
    /// a <see cref="WatermarkEvent"/>.</summary>
    [Experimental]
    void EmitWatermark(WatermarkEvent watermark);
}

/// <summary>
/// A stream operator is supplied with an object of this interface that can be used to emit elements and other
/// messages, such as barriers and watermarks, from an operator.
/// </summary>
/// <typeparam name="T">The type of the elements that can be emitted.</typeparam>
[PublicEvolving]
public interface IOutput<in T> : ICollector<T>, IOutput
{
}
