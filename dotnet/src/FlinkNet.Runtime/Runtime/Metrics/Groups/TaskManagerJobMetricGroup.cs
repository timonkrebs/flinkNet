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
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Util.Concurrent;

namespace FlinkNet.Runtime.Metrics.Groups;

/// <summary>
/// Special <see cref="IMetricGroup"/> representing everything belonging to a specific job, running on the
/// TaskManager.
///
/// <para>Contains extra logic for adding Tasks (<see cref="TaskMetricGroup"/>).</para>
/// </summary>
[Internal]
public class TaskManagerJobMetricGroup : JobMetricGroup
{
    /// <summary>Map from execution attempt ID (task identifier) to task metrics.</summary>
    private readonly Dictionary<ExecutionAttemptID, TaskMetricGroup> _tasks = [];

    public TaskManagerJobMetricGroup(
        IMetricRegistry registry, TaskManagerMetricGroup parent, JobID jobId, string? jobName)
        : base(
            registry,
            parent,
            jobId,
            jobName,
            registry.ScopeFormats.TaskManagerJobFormat.FormatScope(parent, jobId, jobName)) =>
        Parent = parent;

    public TaskManagerMetricGroup Parent { get; }

    protected override IEnumerable<ComponentMetricGroup> SubComponents => _tasks.Values;

    // ------------------------------------------------------------------------
    //  adding / removing tasks
    // ------------------------------------------------------------------------

    /// <summary>Returns the metrics of a task, or null if this group is closed.</summary>
    public virtual TaskMetricGroup? AddTask(ExecutionAttemptID executionAttemptId, string taskName)
    {
        ArgumentNullException.ThrowIfNull(executionAttemptId);
        ArgumentNullException.ThrowIfNull(taskName);

        using (Synchronized.On(Lock))
        {
            if (IsClosed)
            {
                return null;
            }
            if (!_tasks.TryGetValue(executionAttemptId, out TaskMetricGroup? task))
            {
                task = new TaskMetricGroup(Registry, this, executionAttemptId, taskName);
                _tasks.Add(executionAttemptId, task);
            }
            return task;
        }
    }

    public void RemoveTaskMetricGroup(ExecutionAttemptID executionId)
    {
        ArgumentNullException.ThrowIfNull(executionId);

        // this can be a call from Close(), which iterates over the tasks. Changing them here would break the
        // iteration.
        using (Synchronized.On(Lock))
        {
            if (!IsClosed)
            {
                // Keep this group open even if there are no tasks anymore, to re-use it on new task
                // submission. It will be closed by the TM with the release of the last job slot on this TM.
                _tasks.Remove(executionId);
            }
        }
    }
}
