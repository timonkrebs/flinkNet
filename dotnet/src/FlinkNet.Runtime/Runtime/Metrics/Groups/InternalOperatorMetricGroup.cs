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
using FlinkNet.Metrics;
using FlinkNet.Metrics.Groups;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Metrics.Dump;
using FlinkNet.Runtime.Metrics.Scope;

namespace FlinkNet.Runtime.Metrics.Groups;

/// <summary>Special <see cref="IMetricGroup"/> representing an Operator.</summary>
[Internal]
public class InternalOperatorMetricGroup : ComponentMetricGroup, IOperatorMetricGroup
{
    private readonly TaskMetricGroup _parent;

    private readonly string? _operatorName;

    private readonly OperatorID _operatorId;

    private readonly IReadOnlyDictionary<string, string> _additionalVariables;

    internal InternalOperatorMetricGroup(
        IMetricRegistry registry,
        TaskMetricGroup parent,
        OperatorID operatorId,
        string? operatorName,
        IReadOnlyDictionary<string, string> additionalVariables)
        : base(
            registry,
            registry.ScopeFormats.OperatorFormat.FormatScope(parent, operatorId, operatorName),
            parent)
    {
        _parent = parent;
        _operatorId = operatorId;
        _operatorName = operatorName;
        _additionalVariables = additionalVariables;
        IOMetricGroup = new InternalOperatorIOMetricGroup(this);
    }

    public TaskIOMetricGroup TaskIOMetricGroup => _parent.IOMetricGroup;

    public IMetricGroup TaskMetricGroup => _parent;

    /// <summary>The OperatorIOMetricGroup for this operator.</summary>
    public InternalOperatorIOMetricGroup IOMetricGroup { get; }

    IOperatorIOMetricGroup IOperatorMetricGroup.IOMetricGroup => IOMetricGroup;

    protected override IEnumerable<ComponentMetricGroup> SubComponents => [];

    protected internal override QueryScopeInfo.OperatorQueryScopeInfo CreateQueryServiceMetricInfo(
        ICharacterFilter filter) =>
        new(
            _parent.Parent.JobId.ToString(),
            _parent.VertexId.ToString(),
            _parent.SubtaskIndex,
            _parent.AttemptNumber,
            filter.FilterCharacters(_operatorName!));

    protected override void PutVariables(IDictionary<string, string> variables)
    {
        variables[ScopeFormat.ScopeOperatorId] = _operatorId.ToString();
        variables[ScopeFormat.ScopeOperatorName] = _operatorName!;
        foreach ((string name, string value) in _additionalVariables)
        {
            variables[name] = value;
        }
        // we don't enter the subtask_index as the task group does that already
    }

    protected internal override string GetGroupName(ICharacterFilter filter) => "operator";
}
