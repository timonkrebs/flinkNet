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
using FlinkNet.Configuration;
using FlinkNet.Core.Execution;
using FlinkNet.Runtime.State.Heap;

namespace FlinkNet.Runtime.State.Hashmap;

/// <summary>
/// This state backend holds the working state in the memory of the TaskManagers and checkpoints based on the
/// configured <see cref="ICheckpointStorage"/>.
///
/// <para><b>State Size Considerations.</b> Working state is kept in the memory of the TaskManager. If a
/// TaskManager executes multiple tasks concurrently (if the TaskManager has multiple slots, or if
/// slot-sharing is used) then the aggregate state of all tasks needs to fit into that TaskManager's
/// memory.</para>
/// </summary>
[PublicEvolving]
public class HashMapStateBackend : AbstractStateBackend, IConfigurableStateBackend
{
    /// <summary>Creates a copy of this state backend that uses the values defined in the configuration for
    /// fields where that were not yet specified in this state backend.</summary>
    /// <param name="config">The configuration.</param>
    /// <returns>The re-configured variant of the state backend</returns>
    /// <remarks>PORT NOTE: there is nothing to configure as long as the metrics about the latency and size of
    /// state are missing.</remarks>
    public HashMapStateBackend Configure(IReadableConfig config) => this;

    IStateBackend IConfigurableStateBackend.Configure(IReadableConfig config) => Configure(config);

    /// <inheritdoc/>
    public override bool SupportsNoClaimRestoreMode =>
        true; // we never share any files, all snapshots are full

    /// <inheritdoc/>
    public override bool SupportsSavepointFormat(SavepointFormatType formatType) => true;

    /// <inheritdoc/>
    public override AbstractKeyedStateBackend<TKey> CreateKeyedStateBackend<TKey>(
        KeyedStateBackendParameters<TKey> parameters)
    {
        CheckCompressionNotEnabled(parameters.ExecutionConfig);
        return new HeapKeyedStateBackendBuilder<TKey>(
                parameters.KeySerializer,
                parameters.NumberOfKeyGroups,
                parameters.KeyGroupRange,
                parameters.ExecutionConfig,
                parameters.TtlTimeProvider,
                parameters.StateHandles,
                new HeapPriorityQueueSetFactory(
                    parameters.KeyGroupRange, parameters.NumberOfKeyGroups, minimumCapacity: 128),
                asynchronousSnapshots: true,
                parameters.CancelStreamRegistry)
            .Build();
    }

    /// <inheritdoc/>
    public override IOperatorStateBackend CreateOperatorStateBackend(
        OperatorStateBackendParameters parameters)
    {
        CheckCompressionNotEnabled(parameters.ExecutionConfig);
        return new DefaultOperatorStateBackendBuilder(
                parameters.ExecutionConfig,
                asynchronousSnapshots: true,
                parameters.StateHandles,
                parameters.CancelStreamRegistry)
            .Build();
    }
}

/// <summary>A factory that creates an <see cref="HashMapStateBackend"/> from a configuration.</summary>
[PublicEvolving]
public class HashMapStateBackendFactory : IStateBackendFactory<HashMapStateBackend>
{
    /// <inheritdoc/>
    public HashMapStateBackend CreateFromConfig(IReadableConfig config) =>
        new HashMapStateBackend().Configure(config);
}
