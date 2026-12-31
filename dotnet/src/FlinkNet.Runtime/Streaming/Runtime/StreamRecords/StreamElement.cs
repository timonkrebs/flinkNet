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
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;

namespace FlinkNet.Streaming.Runtime.StreamRecords;

/// <summary>An element in a data stream. Can be a record, a Watermark, or a RecordAttributes.</summary>
[Internal]
public abstract class StreamElement
{
    /// <summary>Whether this element is a watermark.</summary>
    public bool IsWatermark => this is Watermark;

    /// <summary>Whether this element is a watermark status.</summary>
    public bool IsWatermarkStatus => this is WatermarkStatus;

    /// <summary>Whether this element is a record.</summary>
    public bool IsRecord => this is StreamRecord;

    /// <summary>Whether this element is a latency marker.</summary>
    public bool IsLatencyMarker => this is LatencyMarker;

    /// <summary>Whether this element is record attributes.</summary>
    public bool IsRecordAttributes => this is RecordAttributes;

    /// <summary>Casts this element into a StreamRecord.</summary>
    /// <returns>This element as a stream record.</returns>
    /// <exception cref="InvalidCastException">Thrown, if this element is actually not a stream record with a
    /// value of the given type.</exception>
    public StreamRecord<T> AsRecord<T>() => (StreamRecord<T>)this;

    /// <summary>Casts this element into a Watermark.</summary>
    /// <returns>This element as a Watermark.</returns>
    /// <exception cref="InvalidCastException">Thrown, if this element is actually not a
    /// Watermark.</exception>
    public Watermark AsWatermark() => (Watermark)this;

    /// <summary>Casts this element into a WatermarkStatus.</summary>
    /// <returns>This element as a WatermarkStatus.</returns>
    /// <exception cref="InvalidCastException">Thrown, if this element is actually not a Watermark
    /// Status.</exception>
    public WatermarkStatus AsWatermarkStatus() => (WatermarkStatus)this;

    /// <summary>Casts this element into a LatencyMarker.</summary>
    /// <returns>This element as a LatencyMarker.</returns>
    /// <exception cref="InvalidCastException">Thrown, if this element is actually not a
    /// LatencyMarker.</exception>
    public LatencyMarker AsLatencyMarker() => (LatencyMarker)this;

    /// <summary>Casts this element into a RecordAttributes.</summary>
    /// <returns>This element as a RecordAttributes.</returns>
    /// <exception cref="InvalidCastException">Thrown, if this element is actually not a
    /// RecordAttributes.</exception>
    public RecordAttributes AsRecordAttributes() => (RecordAttributes)this;
}
