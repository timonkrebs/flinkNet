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
/// Pre-defined metrics for the reader of a source.
///
/// <para>You should only update the metrics in the main operator thread.</para>
/// </summary>
[PublicEvolving]
public interface ISourceReaderMetricGroup : IOperatorMetricGroup
{
    /// <summary>The total number of records that failed to consume, process, or emit.</summary>
    ICounter NumRecordsInErrorsCounter { get; }

    /// <summary>
    /// Sets an optional gauge for the number of bytes that have not been fetched by the source, e.g. the
    /// remaining bytes in a file after the file descriptor reading position.
    ///
    /// <para>Note that not every source can report this metric in a plausible and efficient way.</para>
    /// </summary>
    void SetPendingBytesGauge(IGauge<long> pendingBytesGauge);

    /// <summary>
    /// Sets an optional gauge for the number of records that have not been fetched by the source, e.g. the
    /// available records after the consumer offset in a Kafka partition.
    ///
    /// <para>Note that not every source can report this metric in a plausible and efficient way.</para>
    /// </summary>
    void SetPendingRecordsGauge(IGauge<long> pendingRecordsGauge);
}
