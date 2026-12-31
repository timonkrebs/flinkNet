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
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.State;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>This class finalizes <see cref="OperatorSnapshotFutures"/>. Each object is created with a
/// <see cref="OperatorSnapshotFutures"/> that is executed. The object can then deliver the results from the
/// execution as <see cref="OperatorSubtaskState"/>.</summary>
public class OperatorSnapshotFinalizer
{
    /// <param name="jobManagerOwnedState">The state for the job manager.</param>
    /// <param name="taskLocalState">The local copy of the state.</param>
    public OperatorSnapshotFinalizer(
        OperatorSubtaskState jobManagerOwnedState, OperatorSubtaskState taskLocalState)
    {
        ArgumentNullException.ThrowIfNull(jobManagerOwnedState);
        ArgumentNullException.ThrowIfNull(taskLocalState);
        JobManagerOwnedState = jobManagerOwnedState;
        TaskLocalState = taskLocalState;
    }

    /// <summary>Runs the futures that are not done yet, one after the other.</summary>
    public static OperatorSnapshotFinalizer Create(OperatorSnapshotFutures snapshotFutures)
    {
        ArgumentNullException.ThrowIfNull(snapshotFutures);

        SnapshotResult<IKeyedStateHandle> keyedManaged =
            FutureUtils.RunIfNotDoneAndGet(snapshotFutures.KeyedStateManagedFuture);

        SnapshotResult<IKeyedStateHandle> keyedRaw =
            FutureUtils.RunIfNotDoneAndGet(snapshotFutures.KeyedStateRawFuture);

        SnapshotResult<IOperatorStateHandle> operatorManaged =
            FutureUtils.RunIfNotDoneAndGet(snapshotFutures.OperatorStateManagedFuture);

        SnapshotResult<IOperatorStateHandle> operatorRaw =
            FutureUtils.RunIfNotDoneAndGet(snapshotFutures.OperatorStateRawFuture);

        var jobManagerOwnedState = new OperatorSubtaskState
        {
            ManagedOperatorState =
                StateObjectCollection.SingletonOrEmpty(operatorManaged.JobManagerOwnedSnapshot),
            RawOperatorState = StateObjectCollection.SingletonOrEmpty(operatorRaw.JobManagerOwnedSnapshot),
            ManagedKeyedState = StateObjectCollection.SingletonOrEmpty(keyedManaged.JobManagerOwnedSnapshot),
            RawKeyedState = StateObjectCollection.SingletonOrEmpty(keyedRaw.JobManagerOwnedSnapshot),
        };

        var taskLocalState = new OperatorSubtaskState
        {
            ManagedOperatorState = StateObjectCollection.SingletonOrEmpty(operatorManaged.TaskLocalSnapshot),
            RawOperatorState = StateObjectCollection.SingletonOrEmpty(operatorRaw.TaskLocalSnapshot),
            ManagedKeyedState = StateObjectCollection.SingletonOrEmpty(keyedManaged.TaskLocalSnapshot),
            RawKeyedState = StateObjectCollection.SingletonOrEmpty(keyedRaw.TaskLocalSnapshot),
        };

        return new OperatorSnapshotFinalizer(jobManagerOwnedState, taskLocalState);
    }

    /// <summary>Primary replica of the operator subtask state for report to JM.</summary>
    public OperatorSubtaskState JobManagerOwnedState { get; }

    /// <summary>Secondary replica of the operator subtask state for faster, local recovery on TM.</summary>
    public OperatorSubtaskState TaskLocalState { get; }
}
