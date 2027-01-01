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

using FlinkNet.Runtime.Accumulators;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.ExecutionGraphs;

namespace FlinkNet.Runtime.TaskManager;

/// <summary>
/// This class represents an update about a task's execution state.
///
/// <para>PORT NOTE: Java serializes the exception, since it may be one of the user code, for which the
/// receiver needs a special class loader. .NET cannot serialize exceptions. This also has to be solved for
/// RPC between processes, which the port does not have yet.</para>
/// </summary>
/// <param name="executionId">the ID of the task execution whose state is to be reported</param>
/// <param name="executionState">the execution state to be reported</param>
/// <param name="error">an optional error</param>
/// <param name="accumulators">The flink and user-defined accumulators which may be null.</param>
/// <param name="ioMetrics">how much the task has read and written, or null</param>
public class TaskExecutionState(
    ExecutionAttemptID executionId,
    ExecutionState executionState,
    Exception? error = null,
    AccumulatorSnapshot? accumulators = null,
    IOMetrics? ioMetrics = null)
{
    /// <summary>The ID of the task this result belongs to.</summary>
    public ExecutionAttemptID ID { get; } = executionId;

    /// <summary>The new execution state of the task.</summary>
    public ExecutionState ExecutionState { get; } = executionState;

    /// <summary>The attached exception, or null, if the status update is no failure with an associated
    /// exception.</summary>
    public Exception? Error { get; } = error;

    public AccumulatorSnapshot? Accumulators { get; } = accumulators;

    public IOMetrics? IOMetrics { get; } = ioMetrics;

    /// <summary>As in Java, it does not matter which exceptions the objects have.</summary>
    public override bool Equals(object? obj) =>
        obj is TaskExecutionState other
            && other.ID.Equals(ID)
            && other.ExecutionState == ExecutionState
            && other.Error is null == Error is null;

    public override int GetHashCode() => HashCode.Combine(ID, ExecutionState);

    public override string ToString() =>
        $"TaskExecutionState executionId={ID}, state={ExecutionState}, error="
            + (Error is null ? "(null)" : $"{Error.GetType()}: {Error.Message}");
}
