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
using FlinkNet.Api.Common.EventTime;

namespace FlinkNet.Api.Connector.Source;

/// <summary>
/// The <see cref="ISourceOutput{T}"/> is the gateway for a <see cref="ISourceReader{T, TSplit}"/> to emit the
/// produced records and watermarks.
///
/// <para>A source reader may have multiple outputs, scoped to individual <i>source splits</i>. That way,
/// streams of events from different splits can be identified and treated separately, for example for
/// watermark generation, or event-time skew handling.</para>
/// </summary>
/// <typeparam name="T">The type of the emitted records.</typeparam>
[Public]
public interface ISourceOutput<in T> : IWatermarkOutput
{
    /// <summary>
    /// Emit a record without a timestamp.
    ///
    /// <para>Use this method if the source system does not have a notion of records with timestamps.</para>
    ///
    /// <para>The events later pass through an <see cref="ITimestampAssigner{T}"/>, which attaches a timestamp
    /// to the event based on the event's contents. For example a file source with JSON records would not have
    /// a generic timestamp from the file reading and JSON parsing process, and thus use this method to
    /// produce initially a record without a timestamp. The timestamp assigner in the next step would be used
    /// to extract a timestamp from a field of the JSON object.</para>
    /// </summary>
    /// <param name="record">The record to emit.</param>
    void Collect(T record);

    /// <summary>
    /// Emit a record with a timestamp.
    ///
    /// <para>Use this method if the source system has timestamps attached to records. Typical examples would
    /// be Logs, PubSubs, or Message Queues, like Kafka or Kinesis, which store a timestamp with each
    /// event.</para>
    ///
    /// <para>The events typically still pass through an <see cref="ITimestampAssigner{T}"/>, which may decide
    /// to either use this source-provided timestamp, or replace it with a timestamp stored within the event
    /// (for example if the event was a JSON object one could configure a timestamp assigner that extracts one
    /// of the object's fields and uses that as a timestamp).</para>
    /// </summary>
    /// <param name="record">The record to emit.</param>
    /// <param name="timestamp">The timestamp of the record.</param>
    void Collect(T record, long timestamp);
}
