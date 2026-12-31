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
using FlinkNet.Api.Common;
using FlinkNet.Metrics;
using FlinkNet.Runtime.Metrics.Dump;
using FlinkNet.Runtime.Metrics.Scope;

namespace FlinkNet.Runtime.Metrics.Groups;

/// <summary>Special abstract <see cref="IMetricGroup"/> representing everything belonging to a specific
/// job.</summary>
[Internal]
public abstract class JobMetricGroup : ComponentMetricGroup
{
    protected JobMetricGroup(
        IMetricRegistry registry, ComponentMetricGroup parent, JobID jobId, string? jobName, string[] scope)
        : base(registry, scope, parent)
    {
        JobId = jobId;
        JobName = jobName;
    }

    /// <summary>The ID of the job represented by this metrics group.</summary>
    public JobID JobId { get; }

    /// <summary>The name of the job represented by this metrics group.</summary>
    public string? JobName { get; }

    protected internal override QueryScopeInfo.JobQueryScopeInfo CreateQueryServiceMetricInfo(
        ICharacterFilter filter) => new(JobId.ToString());

    protected override void PutVariables(IDictionary<string, string> variables)
    {
        variables[ScopeFormat.ScopeJobId] = JobId.ToString();
        variables[ScopeFormat.ScopeJobName] = JobName!;
    }

    protected internal override string GetGroupName(ICharacterFilter filter) => "job";
}
