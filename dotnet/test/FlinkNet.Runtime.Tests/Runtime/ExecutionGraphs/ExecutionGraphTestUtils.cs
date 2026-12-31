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
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Scheduler.Strategy;

namespace FlinkNet.Tests.Runtime.ExecutionGraphs;

/// <summary>A collection of utility methods for testing the ExecutionGraph and its related classes.</summary>
public static class ExecutionGraphTestUtils
{
    public static ExecutionAttemptID CreateExecutionAttemptId() =>
        CreateExecutionAttemptId(new JobVertexID());

    public static ExecutionAttemptID CreateExecutionAttemptId(
        JobVertexID jobVertexId, int subtaskIndex = 0, int attemptNumber = 0) =>
        new(new ExecutionGraphID(), new ExecutionVertexID(jobVertexId, subtaskIndex), attemptNumber);
}
