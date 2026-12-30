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

using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Scheduler.Strategy;

namespace FlinkNet.Runtime.ExecutionGraphs;

/// <summary>Unique identifier for the attempt to execute a tasks. Multiple attempts happen in cases of
/// failures and recovery.</summary>
public class ExecutionAttemptID
{
    private readonly ExecutionGraphID _executionGraphId;

    public ExecutionAttemptID(
        ExecutionGraphID executionGraphId, ExecutionVertexID executionVertexId, int attemptNumber)
    {
        ArgumentNullException.ThrowIfNull(executionGraphId);
        ArgumentNullException.ThrowIfNull(executionVertexId);
        ArgumentOutOfRangeException.ThrowIfNegative(attemptNumber);
        _executionGraphId = executionGraphId;
        ExecutionVertexId = executionVertexId;
        AttemptNumber = attemptNumber;
    }

    public ExecutionVertexID ExecutionVertexId { get; }

    public JobVertexID JobVertexId => ExecutionVertexId.JobVertexId;

    public int SubtaskIndex => ExecutionVertexId.SubtaskIndex;

    public int AttemptNumber { get; }

    public static ExecutionAttemptID RandomId() =>
        new(new ExecutionGraphID(), new ExecutionVertexID(new JobVertexID(0, 0), 0), 0);

    public override bool Equals(object? obj) =>
        obj is ExecutionAttemptID that
            && that.GetType() == GetType()
            && that._executionGraphId.Equals(_executionGraphId)
            && that.ExecutionVertexId.Equals(ExecutionVertexId)
            && that.AttemptNumber == AttemptNumber;

    public override int GetHashCode() =>
        HashCode.Combine(_executionGraphId, ExecutionVertexId, AttemptNumber);

    public override string ToString() =>
        FormattableString.Invariant($"{_executionGraphId}_{ExecutionVertexId}_{AttemptNumber}");
}
