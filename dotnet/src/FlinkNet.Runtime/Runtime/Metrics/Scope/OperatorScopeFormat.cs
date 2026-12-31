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
using FlinkNet.Runtime.Metrics.Groups;
using static System.FormattableString;

namespace FlinkNet.Runtime.Metrics.Scope;

/// <summary>The scope format for the <see cref="InternalOperatorMetricGroup"/>.</summary>
public class OperatorScopeFormat(string format, TaskScopeFormat parentFormat)
    : ScopeFormat(
        format,
        parentFormat,
        [
            ScopeHost, ScopeTaskManagerId, ScopeJobId, ScopeJobName, ScopeTaskVertexId, ScopeTaskAttemptId,
            ScopeTaskName, ScopeTaskSubtaskIndex, ScopeTaskAttemptNum, ScopeOperatorId, ScopeOperatorName,
        ])
{
    public string[] FormatScope(TaskMetricGroup parent, OperatorID operatorId, string? operatorName) =>
        BindVariables(
            parent.Parent.Parent.Hostname,
            parent.Parent.Parent.TaskManagerId,
            ValueOrNull(parent.Parent.JobId),
            ValueOrNull(parent.Parent.JobName),
            ValueOrNull(parent.VertexId),
            ValueOrNull(parent.ExecutionId),
            ValueOrNull(parent.TaskName),
            Invariant($"{parent.SubtaskIndex}"),
            Invariant($"{parent.AttemptNumber}"),
            ValueOrNull(operatorId),
            ValueOrNull(operatorName));
}
