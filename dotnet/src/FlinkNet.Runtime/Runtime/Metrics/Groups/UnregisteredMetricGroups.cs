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
using FlinkNet.Api.Common;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.JobGraphs;

namespace FlinkNet.Runtime.Metrics.Groups;

/// <summary>A collection of safe drop-in replacements for existing
/// <see cref="ComponentMetricGroup"/>s.</summary>
public static class UnregisteredMetricGroups
{
    public static TaskManagerMetricGroup CreateUnregisteredTaskManagerMetricGroup() =>
        new(NoOpMetricRegistry.Instance, "UnregisteredHost", "0");

    public static TaskManagerJobMetricGroup CreateUnregisteredTaskManagerJobMetricGroup() =>
        new UnregisteredTaskManagerJobMetricGroup();

    public static TaskMetricGroup CreateUnregisteredTaskMetricGroup() => new UnregisteredTaskMetricGroup();

    public static InternalOperatorMetricGroup CreateUnregisteredOperatorMetricGroup() =>
        new UnregisteredOperatorMetricGroup(CreateUnregisteredTaskMetricGroup());

    /// <summary>A safe drop-in replacement for <see cref="TaskManagerJobMetricGroup"/>s.</summary>
    private sealed class UnregisteredTaskManagerJobMetricGroup()
        : TaskManagerJobMetricGroup(
            NoOpMetricRegistry.Instance,
            CreateUnregisteredTaskManagerMetricGroup(),
            new JobID(0, 0),
            "UnregisteredJob")
    {
        public override TaskMetricGroup AddTask(ExecutionAttemptID executionAttemptId, string taskName) =>
            CreateUnregisteredTaskMetricGroup();
    }

    /// <summary>A safe drop-in replacement for <see cref="TaskMetricGroup"/>s.</summary>
    private sealed class UnregisteredTaskMetricGroup()
        : TaskMetricGroup(
            NoOpMetricRegistry.Instance,
            new UnregisteredTaskManagerJobMetricGroup(),
            DefaultAttemptId,
            "UnregisteredTask")
    {
        private static readonly ExecutionAttemptID DefaultAttemptId = ExecutionAttemptID.RandomId();

        public override InternalOperatorMetricGroup GetOrAddOperator(
            OperatorID operatorId,
            string? operatorName,
            IReadOnlyDictionary<string, string> additionalVariables) =>
            new UnregisteredOperatorMetricGroup(this);
    }

    /// <summary>A safe drop-in replacement for <see cref="InternalOperatorMetricGroup"/>s.</summary>
    private sealed class UnregisteredOperatorMetricGroup(TaskMetricGroup parent)
        : InternalOperatorMetricGroup(
            NoOpMetricRegistry.Instance,
            parent,
            new OperatorID(0, 0),
            "UnregisteredOperator",
            ImmutableDictionary<string, string>.Empty);
}
