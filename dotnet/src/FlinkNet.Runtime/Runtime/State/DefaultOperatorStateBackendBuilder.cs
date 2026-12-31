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

using FlinkNet.Api.Common;
using FlinkNet.Core.Fs;

namespace FlinkNet.Runtime.State;

/// <summary>Builder class for <see cref="DefaultOperatorStateBackend"/> which handles all necessary
/// initializations and clean ups.</summary>
/// <param name="executionConfig">The execution configuration.</param>
/// <param name="asynchronousSnapshots">Flag to de/activate asynchronous snapshots.</param>
/// <param name="stateHandles">State handles for restore.</param>
/// <param name="cancelStreamRegistry">Stops the restoring when it is closed.</param>
public class DefaultOperatorStateBackendBuilder(
    ExecutionConfig executionConfig,
    bool asynchronousSnapshots,
    IEnumerable<IOperatorStateHandle?> stateHandles,
    CloseableRegistry cancelStreamRegistry)
{
    /// <summary>Creates the backend, and restores its state.</summary>
    /// <exception cref="BackendBuildingException">If the state cannot be restored.</exception>
    public DefaultOperatorStateBackend Build()
    {
        var registeredOperatorStates = new Dictionary<string, PartitionableListState>();
        var registeredBroadcastStates = new Dictionary<string, HeapBroadcastState>();
        try
        {
            new OperatorStateRestoreOperation(
                    cancelStreamRegistry, registeredOperatorStates, registeredBroadcastStates, stateHandles)
                .Restore();
        }
        catch (Exception e)
        {
            throw new BackendBuildingException("Failed when trying to restore operator state backend", e);
        }

        var cancelStreamRegistryForBackend = new CloseableRegistry();
        return new DefaultOperatorStateBackend(
            executionConfig,
            cancelStreamRegistryForBackend,
            registeredOperatorStates,
            registeredBroadcastStates,
            new SnapshotStrategyRunner<
                IOperatorStateHandle,
                DefaultOperatorStateBackendSnapshotStrategy.DefaultOperatorStateBackendSnapshotResources>(
                    "DefaultOperatorStateBackend snapshot",
                    new DefaultOperatorStateBackendSnapshotStrategy(
                        registeredOperatorStates, registeredBroadcastStates),
                    cancelStreamRegistryForBackend,
                    asynchronousSnapshots
                        ? SnapshotExecutionType.Asynchronous
                        : SnapshotExecutionType.Synchronous));
    }
}
