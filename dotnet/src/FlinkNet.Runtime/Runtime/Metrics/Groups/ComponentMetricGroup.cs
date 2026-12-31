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
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Util.Concurrent;

namespace FlinkNet.Runtime.Metrics.Groups;

/// <summary>
/// Abstract <see cref="IMetricGroup"/> for system components (e.g., TaskManager, Job, Task, Operator).
///
/// <para>Usually, the scope of metrics is simply the hierarchy of the containing groups. For example the
/// Metric <c>"MyMetric"</c> in group <c>"B"</c> nested in group <c>"A"</c> would have a fully scoped name of
/// <c>"A.B.MyMetric"</c>, with <c>"A.B"</c> being the Metric's scope.</para>
///
/// <para>Component groups, however, have configurable scopes. This allow users to include or exclude certain
/// identifiers from the scope. The scope for metrics belonging to the "Task" group could for example include
/// the task attempt number (more fine grained identification), or exclude it (for continuity of the namespace
/// across failure and recovery).</para>
/// </summary>
[Internal]
public abstract class ComponentMetricGroup : AbstractMetricGroup
{
    /// <summary>Creates a new ComponentMetricGroup.</summary>
    /// <param name="registry">registry to register new metrics with</param>
    /// <param name="scope">the scope of the group</param>
    /// <param name="parent">the group that contains this one</param>
    protected ComponentMetricGroup(IMetricRegistry registry, string[] scope, AbstractMetricGroup? parent)
        : base(registry, scope, parent)
    {
    }

    /// <summary>All component metric groups that are contained in this component metric group.</summary>
    protected abstract IEnumerable<ComponentMetricGroup> SubComponents { get; }

    /// <summary>Closes the component group by removing and closing all metrics and subgroups (inherited from
    /// <see cref="AbstractMetricGroup"/>), plus closing and removing all dedicated component
    /// subgroups.</summary>
    public override void Close()
    {
        using (Synchronized.On(Lock))
        {
            if (IsClosed)
            {
                return;
            }

            // remove all metrics and generic subgroups
            base.Close();

            // remove and close all subcomponent metrics
            foreach (ComponentMetricGroup group in SubComponents)
            {
                group.Close();
            }
        }
    }
}
