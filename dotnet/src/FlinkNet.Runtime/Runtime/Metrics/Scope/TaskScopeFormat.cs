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

using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.Metrics.Groups;
using static System.FormattableString;

namespace FlinkNet.Runtime.Metrics.Scope;

/// <summary>The scope format for the <see cref="TaskMetricGroup"/>.</summary>
public class TaskScopeFormat(string format, TaskManagerJobScopeFormat parentFormat)
    : ScopeFormat(
        format,
        parentFormat,
        [
            ScopeHost, ScopeTaskManagerId, ScopeJobId, ScopeJobName, ScopeTaskVertexId, ScopeTaskAttemptId,
            ScopeTaskName, ScopeTaskSubtaskIndex, ScopeTaskAttemptNum,
        ])
{
    public string[] FormatScope(
        TaskManagerJobMetricGroup parent, ExecutionAttemptID attemptId, string taskName) =>
        BindVariables(
            parent.Parent.Hostname,
            parent.Parent.TaskManagerId,
            ValueOrNull(parent.JobId),
            ValueOrNull(parent.JobName),
            ValueOrNull(attemptId.JobVertexId),
            ValueOrNull(attemptId),
            ValueOrNull(taskName),
            Invariant($"{attemptId.SubtaskIndex}"),
            Invariant($"{attemptId.AttemptNumber}"));
}
