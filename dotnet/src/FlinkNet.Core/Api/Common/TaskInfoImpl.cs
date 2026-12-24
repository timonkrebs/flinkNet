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

using System.Globalization;
using FlinkNet.Annotations;

namespace FlinkNet.Api.Common;

/// <summary>The default implementation of <see cref="ITaskInfo"/>.</summary>
[Internal]
public class TaskInfoImpl : ITaskInfo
{
    public TaskInfoImpl(
        string taskName,
        int maxNumberOfParallelSubtasks,
        int indexOfSubtask,
        int numberOfParallelSubtasks,
        int attemptNumber,
        string allocationIDAsString = "UNKNOWN")
    {
        CheckArgument(indexOfSubtask >= 0, "Task index must be a non-negative number.");
        CheckArgument(maxNumberOfParallelSubtasks >= 1, "Max parallelism must be a positive number.");
        CheckArgument(
            maxNumberOfParallelSubtasks >= numberOfParallelSubtasks,
            "Max parallelism must be >= than parallelism.");
        CheckArgument(numberOfParallelSubtasks >= 1, "Parallelism must be a positive number.");
        CheckArgument(
            indexOfSubtask < numberOfParallelSubtasks, "Task index must be less than parallelism.");
        CheckArgument(attemptNumber >= 0, "Attempt number must be a non-negative number.");
        ArgumentNullException.ThrowIfNull(taskName);
        ArgumentNullException.ThrowIfNull(allocationIDAsString);

        TaskName = taskName;
        MaxNumberOfParallelSubtasks = maxNumberOfParallelSubtasks;
        IndexOfThisSubtask = indexOfSubtask;
        NumberOfParallelSubtasks = numberOfParallelSubtasks;
        AttemptNumber = attemptNumber;
        TaskNameWithSubtasks = string.Create(
            CultureInfo.InvariantCulture,
            $"{taskName} ({indexOfSubtask + 1}/{numberOfParallelSubtasks})#{attemptNumber}");
        AllocationIDAsString = allocationIDAsString;

        static void CheckArgument(bool condition, string message)
        {
            if (!condition)
            {
                throw new ArgumentException(message);
            }
        }
    }

    public string TaskName { get; }

    public int MaxNumberOfParallelSubtasks { get; }

    public int IndexOfThisSubtask { get; }

    public int NumberOfParallelSubtasks { get; }

    public int AttemptNumber { get; }

    public string TaskNameWithSubtasks { get; }

    public string AllocationIDAsString { get; }
}
