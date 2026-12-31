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
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Configuration;
using FlinkNet.Core.Execution;
using FlinkNet.Core.Fs;
using FlinkNet.Metrics;
using FlinkNet.Runtime.State.Ttl;
using CheckpointType = FlinkNet.Runtime.Checkpoint.CheckpointType;

namespace FlinkNet.Runtime.State;

/// <summary>
/// A <b>State Backend</b> defines how the state of a streaming application is stored locally within the
/// cluster. Different State Backends store their state in different fashions, and use different data
/// structures to hold the state of a running application.
///
/// <para>For example, the <see cref="Hashmap.HashMapStateBackend">hashmap state backend</see> keeps working
/// state in the memory of the TaskManager. The backend is lightweight and without additional
/// dependencies.</para>
///
/// <para><b>Raw Bytes Storage and Backends.</b> The state backend creates services for <i>keyed state</i> and
/// <i>operator state</i>. The <see cref="ICheckpointableKeyedStateBackend{TKey}"/> and
/// <see cref="IOperatorStateBackend"/> created by this state backend define how to hold the working state for
/// keys and operators. They also define how to checkpoint that state, frequently using the raw bytes storage
/// (via the <see cref="ICheckpointStreamFactory"/>). However, it is also possible that for example a keyed
/// state backend simply implements the bridge to a key/value store, and that it does not need to store
/// anything in the raw byte storage upon a checkpoint.</para>
///
/// <para><b>Serializability.</b> State Backends need to be serializable, because they distributed across
/// parallel processes (for distributed execution) together with the streaming application code. Because of
/// that, implementations (typically subclasses of <see cref="AbstractStateBackend"/>) are meant to be like
/// <i>factories</i> that create the proper states stores that provide access to the persistent storage and
/// hold the keyed- and operator state data structures. That way, the State Backend can be very lightweight
/// (contain only configurations) which makes it easier to be serializable.</para>
///
/// <para><b>Thread Safety.</b> State backend implementations have to be thread-safe. Multiple threads may be
/// creating keyed-/operator state backends concurrently.</para>
///
/// <para>PORT NOTE: Java's methods for backends that can access state asynchronously are missing.</para>
/// </summary>
[PublicEvolving]
public interface IStateBackend
{
    /// <summary>The name of this backend, default is simple class name.</summary>
    string Name => GetType().Name;

    /// <summary>
    /// Creates a new <see cref="ICheckpointableKeyedStateBackend{TKey}"/> that is responsible for holding
    /// <b>keyed state</b> and checkpointing it.
    ///
    /// <para><i>Keyed State</i> is state where each value is bound to a key.</para>
    /// </summary>
    /// <param name="parameters">The arguments bundle for creating the backend.</param>
    /// <typeparam name="TKey">The type of the keys by which the state is organized.</typeparam>
    /// <returns>The Keyed State Backend for the given job, operator, and key group range.</returns>
    ICheckpointableKeyedStateBackend<TKey> CreateKeyedStateBackend<TKey>(
        KeyedStateBackendParameters<TKey> parameters);

    /// <summary>
    /// Creates a new <see cref="IOperatorStateBackend"/> that can be used for storing operator state.
    ///
    /// <para>Operator state is state that is associated with parallel operator (or function) instances,
    /// rather than with keys.</para>
    /// </summary>
    /// <param name="parameters">The arguments bundle for creating the backend.</param>
    /// <returns>The OperatorStateBackend for operator identified by the job and operator
    /// identifier.</returns>
    IOperatorStateBackend CreateOperatorStateBackend(OperatorStateBackendParameters parameters);

    /// <summary>Whether the state backend uses Flink's managed memory.</summary>
    bool UseManagedMemory => false;

    /// <summary>
    /// Tells if a state backend supports the <see cref="RecoveryClaimMode.NoClaim"/> mode.
    ///
    /// <para>If a state backend supports it, it should create an independent snapshot when it receives
    /// <see cref="CheckpointType.FullCheckpoint"/> in <see cref="ISnapshotable{T}.Snapshot"/>.</para>
    /// </summary>
    bool SupportsNoClaimRestoreMode => false;

    /// <summary>Whether the state backend can write savepoints in a format.</summary>
    bool SupportsSavepointFormat(SavepointFormatType formatType) =>
        formatType == SavepointFormatType.Canonical;
}

/// <summary>
/// Parameters passed to <see cref="IStateBackend.CreateKeyedStateBackend"/>.
///
/// <para>PORT NOTE: Java passes the whole environment of the task, of which only the configuration is needed
/// so far. The registry for queryable state and the metrics about restoring follow with the code that uses
/// them.</para>
/// </summary>
/// <typeparam name="TKey">The type of the keys by which the state is organized.</typeparam>
/// <param name="ExecutionConfig">Creates the serializers of the state.</param>
/// <param name="JobID">The job.</param>
/// <param name="OperatorIdentifier">The operator.</param>
/// <param name="KeySerializer">The serializer of the key.</param>
/// <param name="NumberOfKeyGroups">The number of key-groups aka max parallelism.</param>
/// <param name="KeyGroupRange">Range of key-groups for which the to-be-created backend is
/// responsible.</param>
/// <param name="TtlTimeProvider">Provider for TTL logic to judge about state expiration.</param>
/// <param name="MetricGroup">The group for the metrics of the backend.</param>
/// <param name="StateHandles">The state to restore.</param>
/// <param name="CancelStreamRegistry">The registry to which created closeable objects will be registered
/// during restore.</param>
/// <param name="ManagedMemoryFraction">The fraction of the managed memory that the backend can use.</param>
[PublicEvolving]
public sealed record KeyedStateBackendParameters<TKey>(
    ExecutionConfig ExecutionConfig,
    JobID JobID,
    string OperatorIdentifier,
    TypeSerializer<TKey> KeySerializer,
    int NumberOfKeyGroups,
    KeyGroupRange KeyGroupRange,
    ITtlTimeProvider TtlTimeProvider,
    IMetricGroup MetricGroup,
    IReadOnlyCollection<IKeyedStateHandle> StateHandles,
    CloseableRegistry CancelStreamRegistry,
    double ManagedMemoryFraction = 1.0);

/// <summary>
/// Parameters passed to <see cref="IStateBackend.CreateOperatorStateBackend"/>.
///
/// <para>PORT NOTE: see <see cref="KeyedStateBackendParameters{TKey}"/> for what is missing.</para>
/// </summary>
/// <param name="ExecutionConfig">Creates the serializers of the state.</param>
/// <param name="OperatorIdentifier">The operator.</param>
/// <param name="StateHandles">The state to restore.</param>
/// <param name="CancelStreamRegistry">The registry to which created closeable objects will be registered
/// during restore.</param>
[PublicEvolving]
public sealed record OperatorStateBackendParameters(
    ExecutionConfig ExecutionConfig,
    string OperatorIdentifier,
    IReadOnlyCollection<IOperatorStateHandle> StateHandles,
    CloseableRegistry CancelStreamRegistry);

/// <summary>
/// A factory to create a specific state backend. The state backend creation gets a configuration object that
/// can be used to read further config values.
///
/// <para>The state backend factory is typically specified in the configuration to produce a configured state
/// backend.</para>
/// </summary>
/// <typeparam name="T">The type of the state backend created.</typeparam>
[PublicEvolving]
public interface IStateBackendFactory<out T>
    where T : class, IStateBackend
{
    /// <summary>Creates the state backend, optionally using the given configuration.</summary>
    /// <param name="config">The Flink configuration (loaded by the TaskManager).</param>
    /// <returns>The created state backend.</returns>
    /// <exception cref="IllegalConfigurationException">If the configuration misses critical values, or
    /// specifies invalid values</exception>
    /// <exception cref="IOException">If the state backend initialization failed due to an I/O
    /// exception</exception>
    T CreateFromConfig(IReadableConfig config);
}

/// <summary>An interface for state backends that pick up additional parameters from a
/// configuration.</summary>
[Internal]
public interface IConfigurableStateBackend : IStateBackend
{
    /// <summary>
    /// Creates a variant of the state backend that applies additional configuration parameters.
    ///
    /// <para>Settings that were directly done on the original state backend object in the application program
    /// typically have precedence over setting picked up from the configuration.</para>
    ///
    /// <para>If no configuration is applied, or if the method directly applies configuration values to the
    /// (mutable) state backend object, this method may return the original state backend object. Otherwise it
    /// typically returns a modified copy.</para>
    /// </summary>
    /// <param name="config">The configuration to pick the values from.</param>
    /// <returns>A reconfigured state backend.</returns>
    /// <exception cref="IllegalConfigurationException">Thrown if the configuration contained invalid
    /// entries.</exception>
    IStateBackend Configure(IReadableConfig config);
}
