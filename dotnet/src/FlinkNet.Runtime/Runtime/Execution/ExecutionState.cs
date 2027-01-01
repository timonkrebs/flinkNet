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

namespace FlinkNet.Runtime.Execution;

/// <summary>
/// An enumeration of all states that a task can be in during its execution. Tasks usually start in the state
/// <see cref="Created"/> and switch states according to this diagram:
///
/// <code>
///  CREATED  -> SCHEDULED -> DEPLOYING -> INITIALIZING -> RUNNING -> FINISHED
///     |            |            |          |              |
///     |            |            |    +-----+--------------+
///     |            |            V    V
///     |            |         CANCELLING -----+----> CANCELED
///     |            |                         |
///     |            +-------------------------+
///     |
///     |                                   ... -> FAILED
///     V
/// RECONCILING  -> INITIALIZING | RUNNING | FINISHED | CANCELED | FAILED
/// </code>
///
/// <para>It is possible to enter the <see cref="Reconciling"/> state from <see cref="Created"/> state if job
/// manager fail over, and the <see cref="Reconciling"/> state can switch into any existing task
/// state.</para>
///
/// <para>It is possible to enter the <see cref="Failed"/> state from any other state.</para>
///
/// <para>The states <see cref="Finished"/>, <see cref="Canceled"/>, and <see cref="Failed"/> are considered
/// terminal states.</para>
/// </summary>
public enum ExecutionState
{
    Created,

    Scheduled,

    Deploying,

    Running,

    /// <summary>
    /// This state marks "successfully completed". It can only be reached when a program reaches the "end of
    /// its input". The "end of input" can be reached when consuming a bounded input (fix set of files,
    /// bounded query, etc) or when stopping a program (not cancelling!) which make the input look like it
    /// reached its end at a specific point.
    /// </summary>
    Finished,

    Canceling,

    Canceled,

    Failed,

    Reconciling,

    /// <summary>Restoring last possible valid state of the task if it has it.</summary>
    Initializing,
}

/// <summary>Methods of the <see cref="ExecutionState"/>.</summary>
public static class ExecutionStates
{
    public static bool IsTerminal(this ExecutionState state) =>
        state is ExecutionState.Finished or ExecutionState.Canceled or ExecutionState.Failed;
}
