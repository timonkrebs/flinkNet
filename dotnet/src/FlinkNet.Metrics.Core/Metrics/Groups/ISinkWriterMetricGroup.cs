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

namespace FlinkNet.Metrics.Groups;

/// <summary>
/// Pre-defined metrics for the writer of a sink.
///
/// <para>You should only update the metrics in the main operator thread.</para>
/// </summary>
[PublicEvolving]
public interface ISinkWriterMetricGroup : IOperatorMetricGroup
{
    /// <summary>The total number of records failed to send.</summary>
    ICounter NumRecordsOutErrorsCounter { get; }

    /// <summary>
    /// The total number of records failed to send.
    ///
    /// <para>This metric has the same value as <c>numRecordsOutError</c>.</para>
    /// </summary>
    ICounter NumRecordsSendErrorsCounter { get; }

    /// <summary>
    /// The total number of records that have been sent to the downstream system.
    ///
    /// <para>Note: this counter will count all records the writer sent. From the writer's perspective, these
    /// records have been sent to the downstream system, but the downstream system may have issues to perform
    /// the persistence action within its scope. Therefore, this count may include the number of records that
    /// are failed to write by the downstream system, which should be counted by
    /// <see cref="NumRecordsSendErrorsCounter"/>.</para>
    ///
    /// <para>This metric has the same value as <c>numRecordsOut</c> of the operator.</para>
    /// </summary>
    ICounter NumRecordsSendCounter { get; }

    /// <summary>
    /// The total number of output send bytes since the task started.
    ///
    /// <para>This metric has the same value as <c>numBytesOut</c> of the operator.</para>
    /// </summary>
    ICounter NumBytesSendCounter { get; }

    /// <summary>
    /// Sets an optional gauge for the time it takes to send the last record.
    ///
    /// <para>This metric is an instantaneous value recorded for the last processed record.</para>
    ///
    /// <para>If this metric is eagerly calculated, this metric should NOT be updated for each record.
    /// Instead, update this metric for each batch of record or sample every X records.</para>
    ///
    /// <para>Note for asynchronous sinks, the time must be accessible from the main operator thread. For
    /// example, a <c>volatile</c> field could be set in the async thread and lazily read in the gauge.</para>
    /// </summary>
    void SetCurrentSendTimeGauge(IGauge<long> currentSendTimeGauge);
}
