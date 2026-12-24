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

namespace FlinkNet.Api.Common;

/// <summary>The <see cref="ITaskInfo"/> represents the meta information of current task.</summary>
[PublicEvolving]
public interface ITaskInfo
{
    /// <summary>The task name.</summary>
    string TaskName { get; }

    /// <summary>The max parallelism aka the max number of subtasks.</summary>
    int MaxNumberOfParallelSubtasks { get; }

    /// <summary>The number of this parallel subtask. The numbering starts from 0 and goes up to
    /// parallelism-1 (parallelism as returned by <see cref="NumberOfParallelSubtasks"/>).</summary>
    int IndexOfThisSubtask { get; }

    /// <summary>The parallelism with which the parallel task runs.</summary>
    int NumberOfParallelSubtasks { get; }

    /// <summary>
    /// The attempt number of this parallel subtask. First attempt is numbered 0. The attempt number
    /// corresponds to the number of times this task has been restarted (after failure/cancellation) since
    /// the job was initially started.
    /// </summary>
    int AttemptNumber { get; }

    /// <summary>
    /// The name of the task, appended with the subtask indicator, such as "MyTask (3/6)#1", where 3 would
    /// be (<see cref="IndexOfThisSubtask"/> + 1), and 6 would be <see cref="NumberOfParallelSubtasks"/>, and
    /// 1 would be <see cref="AttemptNumber"/>.
    /// </summary>
    string TaskNameWithSubtasks { get; }

    /// <summary>The allocation id for where this task is executed.</summary>
    string AllocationIDAsString { get; }
}
