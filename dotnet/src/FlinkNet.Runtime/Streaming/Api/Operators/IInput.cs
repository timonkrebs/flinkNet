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

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>An input of an operator. Use <see cref="AbstractStreamOperator{TOut}"/> to implement an operator
/// with one input.</summary>
/// <typeparam name="TIn">The type of the elements that arrive on this input.</typeparam>
[PublicEvolving]
public interface IInput<TIn>
{
    /// <summary>Processes one element that arrived on this input. This method is guaranteed to not be called
    /// concurrently with other methods of the operator.</summary>
    void ProcessElement(StreamRecord<TIn> element);

    /// <summary>Processes a <see cref="Watermark"/> that arrived on this input. This method is guaranteed to
    /// not be called concurrently with other methods of the operator.</summary>
    /// <seealso cref="Watermark"/>
    void ProcessWatermark(Watermark mark);

    /// <summary>Processes a <see cref="WatermarkStatus"/> that arrived on this input. This method is
    /// guaranteed to not be called concurrently with other methods of the operator.</summary>
    /// <seealso cref="WatermarkStatus"/>
    void ProcessWatermarkStatus(WatermarkStatus watermarkStatus);

    /// <summary>Processes a <see cref="LatencyMarker"/> that arrived on this input. This method is guaranteed
    /// to not be called concurrently with other methods of the operator.</summary>
    /// <seealso cref="LatencyMarker"/>
    void ProcessLatencyMarker(LatencyMarker latencyMarker);

    /// <summary>Set the correct key context before processing the <paramref name="record"/>. Used for example
    /// to extract key from the <paramref name="record"/> and pass that key to the state backends. This method
    /// is guaranteed to not be called concurrently with other methods of the operator.</summary>
    void SetKeyContextElement(StreamRecord<TIn> record);

    /// <summary>Processes a <see cref="RecordAttributes"/> that arrived at this input. This method is
    /// guaranteed to not be called concurrently with other methods of the operator.</summary>
    [Experimental]
    void ProcessRecordAttributes(RecordAttributes recordAttributes)
    {
    }

    /// <summary>Processes a <see cref="FlinkNet.Api.Common.Watermarks.IWatermark"/> that arrived at this
    /// input, wrapped in a <see cref="WatermarkEvent"/>.</summary>
    [Experimental]
    void ProcessWatermark(WatermarkEvent watermark)
    {
    }
}
