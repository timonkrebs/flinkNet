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
using FlinkNet.Runtime.JobGraphs;

namespace FlinkNet.Streaming.Runtime.StreamRecords;

/// <summary>
/// Special record type carrying a timestamp of its creation time at a source operator and the vertexId and
/// subtask index of the operator.
///
/// <para>At sinks, the marker can be used to approximate the time a record needs to travel through the
/// dataflow.</para>
/// </summary>
/// <param name="markedTime">The time the latency mark is denoting.</param>
/// <param name="operatorId">The source operator.</param>
/// <param name="subtaskIndex">The index of the parallel instance of the source.</param>
[PublicEvolving]
public sealed class LatencyMarker(long markedTime, OperatorID operatorId, int subtaskIndex) : StreamElement
{
    /// <summary>The timestamp marked by the LatencyMarker.</summary>
    public long MarkedTime { get; } = markedTime;

    public OperatorID OperatorId { get; } = operatorId;

    public int SubtaskIndex { get; } = subtaskIndex;

    // ------------------------------------------------------------------------

    public override bool Equals(object? obj) =>
        obj is LatencyMarker that && MarkedTime == that.MarkedTime && OperatorId.Equals(that.OperatorId)
            && SubtaskIndex == that.SubtaskIndex;

    public override int GetHashCode() => HashCode.Combine(MarkedTime, OperatorId, SubtaskIndex);

    public override string ToString() =>
        FormattableString.Invariant($"LatencyMarker{{markedTime={MarkedTime}, operatorId={OperatorId}, ")
            + FormattableString.Invariant($"subtaskIndex={SubtaskIndex}}}");
}
