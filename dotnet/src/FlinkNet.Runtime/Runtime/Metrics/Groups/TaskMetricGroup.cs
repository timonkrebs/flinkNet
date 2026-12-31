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

using System.Collections.Immutable;
using FlinkNet.Annotations;
using FlinkNet.Metrics;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Metrics.Dump;
using FlinkNet.Runtime.Metrics.Scope;
using FlinkNet.Runtime.Metrics.Util;
using FlinkNet.Util.Concurrent;
using static System.FormattableString;

namespace FlinkNet.Runtime.Metrics.Groups;

/// <summary>
/// Special <see cref="IMetricGroup"/> representing a Flink runtime Task.
///
/// <para>Contains extra logic for adding operators.</para>
/// </summary>
[Internal]
public class TaskMetricGroup : ComponentMetricGroup
{
    /// <summary>The metrics of the operators. Unique ids only exist in streaming, so the name is part of the
    /// key.</summary>
    private readonly Dictionary<(OperatorID, string?), InternalOperatorMetricGroup> _operators = [];

    internal TaskMetricGroup(
        IMetricRegistry registry,
        TaskManagerJobMetricGroup parent,
        ExecutionAttemptID executionId,
        string taskName)
        : base(registry, registry.ScopeFormats.TaskFormat.FormatScope(parent, executionId, taskName), parent)
    {
        ArgumentNullException.ThrowIfNull(taskName);
        Parent = parent;
        ExecutionId = executionId;
        TaskName = taskName;
        IOMetricGroup = new TaskIOMetricGroup(this);
    }

    // ------------------------------------------------------------------------
    //  properties
    // ------------------------------------------------------------------------

    public TaskManagerJobMetricGroup Parent { get; }

    /// <summary>The execution Id uniquely identifying the executed task represented by this metrics
    /// group.</summary>
    public ExecutionAttemptID ExecutionId { get; }

    public JobVertexID VertexId => ExecutionId.JobVertexId;

    public string TaskName { get; }

    public int SubtaskIndex => ExecutionId.SubtaskIndex;

    public int AttemptNumber => ExecutionId.AttemptNumber;

    /// <summary>The TaskIOMetricGroup for this task.</summary>
    public TaskIOMetricGroup IOMetricGroup { get; }

    protected override IEnumerable<ComponentMetricGroup> SubComponents => _operators.Values;

    // ------------------------------------------------------------------------
    //  operators and cleanup
    // ------------------------------------------------------------------------

    public InternalOperatorMetricGroup GetOrAddOperator(string? operatorName) =>
        GetOrAddOperator(
            OperatorID.FromJobVertexID(VertexId), operatorName, ImmutableDictionary<string, string>.Empty);

    public virtual InternalOperatorMetricGroup GetOrAddOperator(
        OperatorID operatorId, string? operatorName, IReadOnlyDictionary<string, string> additionalVariables)
    {
        string? truncatedOperatorName = MetricUtils.TruncateOperatorName(operatorName);

        using (Synchronized.On(Lock))
        {
            if (!_operators.TryGetValue((operatorId, truncatedOperatorName), out var group))
            {
                group = new InternalOperatorMetricGroup(
                    Registry, this, operatorId, truncatedOperatorName, additionalVariables);
                _operators.Add((operatorId, truncatedOperatorName), group);
            }
            return group;
        }
    }

    public override void Close()
    {
        base.Close();

        Parent.RemoveTaskMetricGroup(ExecutionId);
    }

    // ------------------------------------------------------------------------
    //  Component Metric Group Specifics
    // ------------------------------------------------------------------------

    protected internal override QueryScopeInfo.TaskQueryScopeInfo CreateQueryServiceMetricInfo(
        ICharacterFilter filter) =>
        new(Parent.JobId.ToString(), VertexId.ToString(), SubtaskIndex, AttemptNumber);

    protected override void PutVariables(IDictionary<string, string> variables)
    {
        variables[ScopeFormat.ScopeTaskVertexId] = VertexId.ToString();
        variables[ScopeFormat.ScopeTaskName] = TaskName;
        variables[ScopeFormat.ScopeTaskAttemptId] = ExecutionId.ToString();
        variables[ScopeFormat.ScopeTaskAttemptNum] = Invariant($"{AttemptNumber}");
        variables[ScopeFormat.ScopeTaskSubtaskIndex] = Invariant($"{SubtaskIndex}");
    }

    protected internal override string GetGroupName(ICharacterFilter filter) => "task";
}
