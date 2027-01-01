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
using FlinkNet.Runtime.JobGraphs.Tasks;
using FlinkNet.Util;

namespace FlinkNet.Runtime.ExecutionGraphs;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Container class for operator/task specific information which are stored at the
/// <c>ExecutionJobVertex</c>. This information is shared by all sub tasks of this operator.</summary>
/// <param name="JobVertexId">Job vertex id of the associated job vertex.</param>
/// <param name="TaskName">Name of the task.</param>
/// <param name="NumberOfSubtasks">The number of subtasks for this operator.</param>
/// <param name="MaxNumberOfSubtasks">The maximum parallelism == number of key groups.</param>
/// <param name="InvokableClassName">Name of the <see cref="ITaskInvokable"/> to run, see
/// <see cref="InstantiationUtil.GetPortableTypeName"/>.</param>
/// <param name="TaskConfiguration">Configuration for the task. Every subtask works with its own copy.</param>
public sealed record TaskInformation(
    JobVertexID JobVertexId,
    string TaskName,
    int NumberOfSubtasks,
    int MaxNumberOfSubtasks,
    string InvokableClassName,
    Configuration TaskConfiguration);
