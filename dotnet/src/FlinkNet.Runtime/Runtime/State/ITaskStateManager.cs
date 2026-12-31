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

namespace FlinkNet.Runtime.State;

/// <summary>
/// This interface provides methods to report and retrieve state for a task.
///
/// <para>When a checkpoint or savepoint is triggered on a task, it will create snapshots for all stream
/// operator instances it owns. All operator snapshots from the task are then reported via this interface. A
/// typical implementation will dispatch and forward the reported state information to interested parties such
/// as the checkpoint coordinator or a local state store.</para>
///
/// <para>This interface also offers the complementary method that provides access to previously saved state
/// of operator instances in the task for restore purposes.</para>
///
/// <para>PORT NOTE: the methods that report snapshots are missing, since the port has no tasks yet.</para>
/// </summary>
public interface ITaskStateManager
{
    /// <summary>Returns means to restore previously reported state of an operator running in the owning
    /// task.</summary>
    /// <param name="operatorID">the id of the operator for which we request state.</param>
    /// <returns>Previous state for the operator. The previous state can be empty if the operator had no
    /// previous state.</returns>
    PrioritizedOperatorSubtaskState PrioritizedOperatorState(OperatorID operatorID);
}
