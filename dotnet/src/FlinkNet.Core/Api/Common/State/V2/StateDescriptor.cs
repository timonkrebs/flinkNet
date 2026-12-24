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
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.TypeUtils;

namespace FlinkNet.Api.Common.State.V2;

/// <summary>
/// Non-generic base of <see cref="StateDescriptor{T}"/>, with everything that does not depend on the type
/// of the value.
///
/// <para>PORT NOTE: stands in for Java's wildcard <c>StateDescriptor&lt;?&gt;</c>.</para>
/// </summary>
[Experimental]
public abstract class StateDescriptor
{
    /// <summary>
    /// An enumeration of the types of supported states.
    ///
    /// <para>PORT NOTE: called <c>Type</c> in Java, see <see cref="State.StateDescriptor.StateType"/>.</para>
    /// </summary>
    [Internal]
    public enum StateType
    {
        Value,
        List,
        Reducing,
        Aggregating,
        Map,
    }

    private protected StateDescriptor(string stateId)
    {
        ArgumentNullException.ThrowIfNull(stateId);
        StateId = stateId;
    }

    // ------------------------------------------------------------------------

    /// <summary>ID that uniquely identifies state created from this state descriptor.</summary>
    public string StateId { get; }

    /// <summary>The specific type of the described state.</summary>
    [Internal]
    public abstract StateType Type { get; }

    /// <summary>The configuration of state time-to-live (TTL), it is disabled by default.</summary>
    public StateTtlConfig TtlConfig { get; private set; } = StateTtlConfig.Disabled;

    /// <summary>
    /// Configures optional activation of state time-to-live (TTL).
    ///
    /// <para>State user value will expire, become unavailable and be cleaned up in storage depending on
    /// configured <see cref="StateTtlConfig"/>.</para>
    /// </summary>
    /// <param name="ttlConfig">configuration of state TTL</param>
    public void EnableTimeToLive(StateTtlConfig ttlConfig)
    {
        ArgumentNullException.ThrowIfNull(ttlConfig);
        TtlConfig = ttlConfig;
    }

    // ------------------------------------------------------------------------

    /// <inheritdoc cref="StateDescriptor{T}.GetSerializer"/>
    public abstract TypeSerializer GetSerializer();

    /// <summary>
    /// Whether the serializer has been initialized. Serializer initialization is lazy, to allow
    /// parametrization of serializers with an <see cref="ExecutionConfig"/> via
    /// <see cref="InitializeSerializerUnlessSet(ExecutionConfig)"/>.
    /// </summary>
    public abstract bool IsSerializerInitialized { get; }

    /// <summary>Initializes the serializer, unless it has been initialized before.</summary>
    /// <param name="executionConfig">The execution config to use when creating the serializer.</param>
    public abstract void InitializeSerializerUnlessSet(ExecutionConfig executionConfig);

    /// <inheritdoc cref="InitializeSerializerUnlessSet(ExecutionConfig)"/>
    /// <param name="serializerFactory">The factory that creates the serializer.</param>
    [Internal]
    public abstract void InitializeSerializerUnlessSet(ISerializerFactory serializerFactory);

    // ------------------------------------------------------------------------

    public override int GetHashCode() => HashCode.Combine(GetType(), StateId);

    /// <summary>
    /// Whether the other object is a descriptor of the same class, with the same id.
    ///
    /// <para>PORT NOTE: this includes the type arguments of the class, unlike in Java, see
    /// <see cref="State.StateDescriptor.Equals(object?)"/>.</para>
    /// </summary>
    public override bool Equals(object? obj) =>
        obj is StateDescriptor other && other.GetType() == GetType() && other.StateId == StateId;
}

/// <summary>
/// Base class for state descriptors. A <c>StateDescriptor</c> is used for creating partitioned State in
/// stateful operations internally.
///
/// <para>PORT NOTE: Java's constructors with a <c>Class</c> have no such parameter here, see
/// <see cref="State.StateDescriptor{TState, T}"/>.</para>
/// </summary>
/// <typeparam name="T">The type of the value of the state object described by this state
/// descriptor.</typeparam>
[Experimental]
public abstract class StateDescriptor<T> : StateDescriptor
{
    /// <summary>The serializer for the type.</summary>
    private readonly StateSerializerReference<T> _typeSerializer;

    /// <summary>Create a new state descriptor with the given stateId and the given type
    /// information.</summary>
    /// <param name="stateId">The stateId of the state descriptor.</param>
    /// <param name="typeInfo">The type information for the values in the state.</param>
    protected StateDescriptor(string stateId, TypeInformation<T> typeInfo)
        : base(stateId) => _typeSerializer = new StateSerializerReference<T>(typeInfo);

    /// <summary>Create a new state descriptor with the given stateId and the given type
    /// serializer.</summary>
    /// <param name="stateId">The stateId of the state descriptor.</param>
    /// <param name="serializer">The type serializer for the values in the state.</param>
    protected StateDescriptor(string stateId, TypeSerializer<T> serializer)
        : base(stateId) => _typeSerializer = new StateSerializerReference<T>(serializer);

    /// <summary>Create a new state descriptor with the given stateId, and with the type information that
    /// <see cref="TypeExtractor"/> creates for the type of the values.</summary>
    /// <param name="stateId">The stateId of the state descriptor.</param>
    /// <exception cref="InvalidTypesException">If the type of the values is not
    /// supported.</exception>
    protected StateDescriptor(string stateId)
        : base(stateId) =>
        _typeSerializer = new StateSerializerReference<T>(TypeExtractor.CreateElementTypeInfo<T>(GetType()));

    // ------------------------------------------------------------------------

    /// <summary>
    /// Returns the serializer of the values in the state. It is only guaranteed to exist after calling
    /// <see cref="InitializeSerializerUnlessSet(ExecutionConfig)"/>.
    /// </summary>
    /// <exception cref="InvalidOperationException">If the serializer has not been
    /// initialized.</exception>
    public override TypeSerializer<T> GetSerializer() => _typeSerializer.Serializer.Duplicate();

    /// <summary>The type information of the values, or null if the descriptor was created with a
    /// serializer.</summary>
    [Internal]
    public TypeInformation<T>? TypeInformation => _typeSerializer.TypeInformation;

    // ------------------------------------------------------------------------

    public override bool IsSerializerInitialized => _typeSerializer.IsInitialized;

    /// <inheritdoc/>
    public override void InitializeSerializerUnlessSet(ExecutionConfig executionConfig) =>
        _typeSerializer.InitializeUnlessSet(executionConfig);

    /// <inheritdoc/>
    [Internal]
    public override void InitializeSerializerUnlessSet(ISerializerFactory serializerFactory) =>
        _typeSerializer.InitializeUnlessSet(serializerFactory);

    public override string ToString() =>
        GetType().Name.Split('`')[0]
            + "{stateId="
            + StateId
            + ", typeSerializer="
            + _typeSerializer
            + ", ttlConfig="
            + TtlConfig
            + "}";
}
