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

using System.Collections.Concurrent;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.TaskManager;
using FlinkNet.Util;

namespace FlinkNet.Tests.TestUtils;

/// <summary>Records what tasks tell their TaskManager.</summary>
public class RecordingTaskManagerActions : ITaskManagerActions
{
    /// <summary>The states that tasks have reported.</summary>
    public ConcurrentQueue<TaskExecutionState> States { get; } = new();

    /// <summary>The errors after which the process should end.</summary>
    public ConcurrentQueue<(string Message, Exception? Cause)> FatalErrors { get; } = new();

    /// <summary>The tasks that should fail.</summary>
    public ConcurrentQueue<(ExecutionAttemptID Task, Exception Cause)> FailedTasks { get; } = new();

    /// <summary>The tasks that have reached the end of their data.</summary>
    public ConcurrentQueue<ExecutionAttemptID> TasksAtEndOfData { get; } = new();

    public virtual void NotifyFatalError(string message, Exception? cause) =>
        FatalErrors.Enqueue((message, cause));

    public virtual void FailTask(ExecutionAttemptID executionAttemptID, Exception cause) =>
        FailedTasks.Enqueue((executionAttemptID, cause));

    public virtual void UpdateTaskExecutionState(TaskExecutionState taskExecutionState) =>
        States.Enqueue(taskExecutionState);

    public virtual void NotifyEndOfData(ExecutionAttemptID executionAttemptID) =>
        TasksAtEndOfData.Enqueue(executionAttemptID);
}

/// <summary>Fails when a task reports a certain state.</summary>
public sealed class FailingTaskManagerActions(ExecutionState failingState) : RecordingTaskManagerActions
{
    public Exception Failure { get; } = new FlinkException("test");

    public override void UpdateTaskExecutionState(TaskExecutionState taskExecutionState)
    {
        base.UpdateTaskExecutionState(taskExecutionState);
        if (taskExecutionState.ExecutionState == failingState)
        {
            throw Failure;
        }
    }
}
