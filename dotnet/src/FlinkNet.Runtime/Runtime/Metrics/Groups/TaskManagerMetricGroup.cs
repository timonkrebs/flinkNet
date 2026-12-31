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
using FlinkNet.Runtime.ClusterFramework.Types;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Metrics.Dump;
using FlinkNet.Runtime.Metrics.Scope;
using FlinkNet.Util.Concurrent;

namespace FlinkNet.Runtime.Metrics.Groups;

/// <summary>
/// Special <see cref="IMetricGroup"/> representing a TaskManager.
///
/// <para>Contains extra logic for adding jobs with tasks, and removing jobs when they do not contain tasks
/// any more</para>
/// </summary>
[Internal]
public class TaskManagerMetricGroup : ComponentMetricGroup
{
    private readonly Dictionary<JobID, TaskManagerJobMetricGroup> _jobs = [];

    internal TaskManagerMetricGroup(IMetricRegistry registry, string hostname, string taskManagerId)
        : base(registry, registry.ScopeFormats.TaskManagerFormat.FormatScope(hostname, taskManagerId), null)
    {
        Hostname = hostname;
        TaskManagerId = taskManagerId;
    }

    public string Hostname { get; }

    public string TaskManagerId { get; }

    public int NumRegisteredJobMetricGroups => _jobs.Count;

    protected override IEnumerable<ComponentMetricGroup> SubComponents => _jobs.Values;

    public static TaskManagerMetricGroup CreateTaskManagerMetricGroup(
        IMetricRegistry metricRegistry, string hostName, ResourceID resourceId) =>
        new(metricRegistry, hostName, resourceId.ToString());

    // ------------------------------------------------------------------------
    //  job groups
    // ------------------------------------------------------------------------

    public virtual TaskManagerJobMetricGroup AddJob(JobID jobId, string? jobName)
    {
        ArgumentNullException.ThrowIfNull(jobId);
        string resolvedJobName = string.IsNullOrEmpty(jobName) ? jobId.ToString() : jobName;

        using (Synchronized.On(Lock))
        {
            if (!_jobs.TryGetValue(jobId, out TaskManagerJobMetricGroup? jobGroup))
            {
                jobGroup = new TaskManagerJobMetricGroup(Registry, this, jobId, resolvedJobName);
                _jobs.Add(jobId, jobGroup);
            }
            return jobGroup;
        }
    }

    [VisibleForTesting]
    public TaskManagerJobMetricGroup? GetJobMetricsGroup(JobID jobId) => _jobs.GetValueOrDefault(jobId);

    public void RemoveJobMetricsGroup(JobID? jobId)
    {
        if (jobId == null)
        {
            return;
        }

        TaskManagerJobMetricGroup? groupToClose;
        using (Synchronized.On(Lock))
        {
            _jobs.Remove(jobId, out groupToClose);
        }
        groupToClose?.Close();
    }

    // ------------------------------------------------------------------------
    //  Component Metric Group Specifics
    // ------------------------------------------------------------------------

    protected internal override QueryScopeInfo.TaskManagerQueryScopeInfo CreateQueryServiceMetricInfo(
        ICharacterFilter filter) => new(TaskManagerId);

    protected override void PutVariables(IDictionary<string, string> variables)
    {
        variables[ScopeFormat.ScopeHost] = Hostname;
        variables[ScopeFormat.ScopeTaskManagerId] = TaskManagerId;
    }

    protected internal override string GetGroupName(ICharacterFilter filter) => "taskmanager";
}
