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

using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.State;

namespace FlinkNet.Tests.TestUtils;

/// <summary>Gives operators the state of a checkpoint.</summary>
/// <param name="jobManagerTaskRestore">The checkpoint, or null for a task that starts without state.</param>
/// <param name="localState">Local copies of the state.</param>
public sealed class TestTaskStateManager(
    JobManagerTaskRestore? jobManagerTaskRestore = null, TaskStateSnapshot? localState = null)
    : ITaskStateManager
{
    /// <summary>The checkpoint, or null for a task that starts without state.</summary>
    public JobManagerTaskRestore? JobManagerTaskRestore { get; set; } = jobManagerTaskRestore;

    /// <summary>Local copies of the state.</summary>
    public TaskStateSnapshot? LocalState { get; set; } = localState;

    public PrioritizedOperatorSubtaskState PrioritizedOperatorState(OperatorID operatorID)
    {
        if (JobManagerTaskRestore is null)
        {
            return PrioritizedOperatorSubtaskState.EmptyNotRestored;
        }

        OperatorSubtaskState? jobManagerSubtaskState =
            JobManagerTaskRestore.TaskStateSnapshot.GetSubtaskStateByOperatorID(operatorID);
        return jobManagerSubtaskState is null
            ? PrioritizedOperatorSubtaskState.Empty(JobManagerTaskRestore.RestoreCheckpointId)
            : PrioritizedOperatorSubtaskState.Create(
                jobManagerSubtaskState,
                [LocalState?.GetSubtaskStateByOperatorID(operatorID)],
                JobManagerTaskRestore.RestoreCheckpointId);
    }
}
