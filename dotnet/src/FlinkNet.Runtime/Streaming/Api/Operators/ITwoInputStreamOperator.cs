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

/// <summary>Interface for stream operators with two inputs. Use <see cref="AbstractStreamOperator{TOut}"/> as
/// a base class if you want to implement a custom operator.</summary>
/// <typeparam name="TIn1">The input type of the operator</typeparam>
/// <typeparam name="TIn2">The input type of the operator</typeparam>
/// <typeparam name="TOut">The output type of the operator</typeparam>
[PublicEvolving]
public interface ITwoInputStreamOperator<TIn1, TIn2, TOut> : IStreamOperator<TOut>
{
    /// <summary>Processes one element that arrived on the first input of this two-input operator. This method
    /// is guaranteed to not be called concurrently with other methods of the operator.</summary>
    void ProcessElement1(StreamRecord<TIn1> element);

    /// <summary>Processes one element that arrived on the second input of this two-input operator. This
    /// method is guaranteed to not be called concurrently with other methods of the operator.</summary>
    void ProcessElement2(StreamRecord<TIn2> element);

    /// <summary>Processes a <see cref="Watermark"/> that arrived on the first input of this two-input
    /// operator. This method is guaranteed to not be called concurrently with other methods of the
    /// operator.</summary>
    /// <seealso cref="Watermark"/>
    void ProcessWatermark1(Watermark mark);

    /// <summary>Processes a <see cref="Watermark"/> that arrived on the second input of this two-input
    /// operator. This method is guaranteed to not be called concurrently with other methods of the
    /// operator.</summary>
    /// <seealso cref="Watermark"/>
    void ProcessWatermark2(Watermark mark);

    /// <summary>Processes a <see cref="LatencyMarker"/> that arrived on the first input of this two-input
    /// operator. This method is guaranteed to not be called concurrently with other methods of the
    /// operator.</summary>
    /// <seealso cref="LatencyMarker"/>
    void ProcessLatencyMarker1(LatencyMarker latencyMarker);

    /// <summary>Processes a <see cref="LatencyMarker"/> that arrived on the second input of this two-input
    /// operator. This method is guaranteed to not be called concurrently with other methods of the
    /// operator.</summary>
    /// <seealso cref="LatencyMarker"/>
    void ProcessLatencyMarker2(LatencyMarker latencyMarker);

    /// <summary>Processes a <see cref="WatermarkStatus"/> that arrived on the first input of this two-input
    /// operator. This method is guaranteed to not be called concurrently with other methods of the
    /// operator.</summary>
    /// <seealso cref="WatermarkStatus"/>
    void ProcessWatermarkStatus1(WatermarkStatus watermarkStatus);

    /// <summary>Processes a <see cref="WatermarkStatus"/> that arrived on the second input of this two-input
    /// operator. This method is guaranteed to not be called concurrently with other methods of the
    /// operator.</summary>
    /// <seealso cref="WatermarkStatus"/>
    void ProcessWatermarkStatus2(WatermarkStatus watermarkStatus);

    /// <summary>Processes a <see cref="RecordAttributes"/> that arrived on the first input of this operator.
    /// This method is guaranteed to not be called concurrently with other methods of the operator.</summary>
    [Experimental]
    void ProcessRecordAttributes1(RecordAttributes recordAttributes)
    {
    }

    /// <summary>Processes a <see cref="RecordAttributes"/> that arrived on the second input of this operator.
    /// This method is guaranteed to not be called concurrently with other methods of the operator.</summary>
    [Experimental]
    void ProcessRecordAttributes2(RecordAttributes recordAttributes)
    {
    }

    /// <summary>Processes a <see cref="FlinkNet.Api.Common.Watermarks.IWatermark"/> that arrived on the first
    /// input of this operator.</summary>
    [Experimental]
    void ProcessWatermark1(WatermarkEvent watermark)
    {
    }

    /// <summary>Processes a <see cref="FlinkNet.Api.Common.Watermarks.IWatermark"/> that arrived on the
    /// second input of this operator.</summary>
    [Experimental]
    void ProcessWatermark2(WatermarkEvent watermark)
    {
    }
}
