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

namespace FlinkNet.Runtime.TaskManager;

/// <summary>Interface for the communication of a task with the TaskExecutor.</summary>
public interface ITaskManagerActions
{
    /// <summary>Notifies the task manager about a fatal error occurred in the task.</summary>
    /// <param name="message">Message to report</param>
    /// <param name="cause">Cause of the fatal error</param>
    void NotifyFatalError(string message, Exception? cause);

    /// <summary>Tells the task manager to fail the given task.</summary>
    /// <param name="executionAttemptID">Execution attempt ID of the task to fail</param>
    /// <param name="cause">Cause of the failure</param>
    void FailTask(ExecutionAttemptID executionAttemptID, Exception cause);

    /// <summary>Notifies the task manager about the task execution state update.</summary>
    /// <param name="taskExecutionState">Task execution state update</param>
    void UpdateTaskExecutionState(TaskExecutionState taskExecutionState);

    /// <summary>Notifies that the task has reached the end of data.</summary>
    /// <param name="executionAttemptID">Execution attempt ID of the task.</param>
    void NotifyEndOfData(ExecutionAttemptID executionAttemptID);
}
