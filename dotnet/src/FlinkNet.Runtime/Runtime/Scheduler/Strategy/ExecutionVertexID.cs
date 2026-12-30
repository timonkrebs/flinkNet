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

namespace FlinkNet.Runtime.Scheduler.Strategy;

/// <summary>Id identifying <c>ExecutionVertex</c>.</summary>
public class ExecutionVertexID
{
    public ExecutionVertexID(JobVertexID jobVertexId, int subtaskIndex)
    {
        if (subtaskIndex < 0)
        {
            throw new ArgumentException("subtaskIndex must be greater than or equal to 0");
        }
        ArgumentNullException.ThrowIfNull(jobVertexId);

        JobVertexId = jobVertexId;
        SubtaskIndex = subtaskIndex;
    }

    public JobVertexID JobVertexId { get; }

    public int SubtaskIndex { get; }

    public override bool Equals(object? obj) =>
        obj is ExecutionVertexID that
            && that.GetType() == GetType()
            && SubtaskIndex == that.SubtaskIndex
            && JobVertexId.Equals(that.JobVertexId);

    public override int GetHashCode() => (31 * JobVertexId.GetHashCode()) + SubtaskIndex;

    public override string ToString() => FormattableString.Invariant($"{JobVertexId}_{SubtaskIndex}");
}
