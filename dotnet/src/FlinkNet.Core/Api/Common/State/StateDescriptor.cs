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
using FlinkNet.Api.Common.State.V2;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.TypeUtils;

namespace FlinkNet.Api.Common.State;

/// <summary>
/// Non-generic base of <see cref="StateDescriptor{TState, T}"/>, with everything that does not depend on
/// the type of the state.
///
/// <para>PORT NOTE: stands in for Java's wildcard <c>StateDescriptor&lt;?, ?&gt;</c>.</para>
/// </summary>
[PublicEvolving]
public abstract class StateDescriptor
{
    /// <summary>
    /// An enumeration of the types of supported states. Used to identify the state type when writing
    /// and restoring checkpoints and savepoints.
    ///
    /// <para>PORT NOTE: called <c>Type</c> in Java. In C#, a property cannot have the same name as a
    /// nested type, and this name would also hide <see cref="System.Type"/>.</para>
    /// </summary>
    // IMPORTANT: Do not change the order of the elements in this enum, ordinal is used in
    // serialization
    public enum StateType
    {
        /// <summary>Only for migrating from old checkpoints/savepoint versions.</summary>
        Unknown,
        Value,
        List,
        Reducing,
        Folding,
        Aggregating,
        Map,
    }

    private protected StateDescriptor(string name)
    {
        ArgumentNullException.ThrowIfNull(name);
        Name = name;
    }

    // ------------------------------------------------------------------------

    /// <summary>Name that uniquely identifies state created from this state descriptor.</summary>
    public string Name { get; }

    public abstract StateType Type { get; }

    /// <summary>The configuration of state time-to-live (TTL), it is disabled by default.</summary>
    [Internal]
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

    /// <inheritdoc cref="StateDescriptor{TState, T}.GetSerializer"/>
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

    /// <summary>
    /// Calls the method of a visitor for this kind of state.
    ///
    /// <para>PORT NOTE: not in Java, where the state backends decide by the <see cref="Type"/>, and cast the
    /// descriptor. In .NET, they need the types of the state to do so.</para>
    /// </summary>
    internal virtual TResult Accept<TResult>(IStateDescriptorVisitor<TResult> visitor) =>
        visitor.VisitOther(this);

    // ------------------------------------------------------------------------
    //  Standard Utils
    // ------------------------------------------------------------------------

    public sealed override int GetHashCode() => HashCode.Combine(GetType(), Name);

    /// <summary>
    /// Whether the other object is a descriptor of the same class, with the same name.
    ///
    /// <para>PORT NOTE: a <c>ValueStateDescriptor&lt;int&gt;</c> and a
    /// <c>ValueStateDescriptor&lt;string&gt;</c> are not equal, because these are two classes in .NET. In
    /// Java, they are the same class.</para>
    /// </summary>
    public sealed override bool Equals(object? obj) =>
        obj is StateDescriptor other && other.GetType() == GetType() && other.Name == Name;
}

/// <summary>
/// Base class for state descriptors. A <c>StateDescriptor</c> is used for creating partitioned
/// <see cref="IState"/> in stateful operations.
///
/// <para>PORT NOTES:</para>
/// <list type="bullet">
///   <item><description>The default value of a state and queryable state are deprecated in Java, and not
///   ported.</description></item>
///   <item><description>Java's constructors with a <c>Class</c> have no such parameter here, because the
///   type is known at runtime. It can be nullable, such as <c>int?</c>. The exception for a type that is
///   not supported is that of the type extraction.</description></item>
/// </list>
/// </summary>
/// <typeparam name="TState">The type of the State objects created from this descriptor.</typeparam>
/// <typeparam name="T">The type of the value of the state object described by this state
/// descriptor.</typeparam>
[PublicEvolving]
public abstract class StateDescriptor<TState, T> : StateDescriptor
    where TState : IState
{
    /// <summary>
    /// The serializer for the type. May be eagerly initialized in the constructor, or lazily once
    /// <see cref="InitializeSerializerUnlessSet(ExecutionConfig)"/> is called.
    /// </summary>
    private readonly StateSerializerReference<T> _serializer;

    /// <summary>Create a new state descriptor with the given name and the given type
    /// serializer.</summary>
    /// <param name="name">The name of the state descriptor.</param>
    /// <param name="serializer">The type serializer for the values in the state.</param>
    protected StateDescriptor(string name, TypeSerializer<T> serializer)
        : base(name) => _serializer = new StateSerializerReference<T>(serializer);

    /// <summary>Create a new state descriptor with the given name and the given type
    /// information.</summary>
    /// <param name="name">The name of the state descriptor.</param>
    /// <param name="typeInfo">The type information for the values in the state.</param>
    protected StateDescriptor(string name, TypeInformation<T> typeInfo)
        : base(name) => _serializer = new StateSerializerReference<T>(typeInfo);

    /// <summary>Create a new state descriptor with the given name, and with the type information that
    /// <see cref="TypeExtractor"/> creates for the type of the values.</summary>
    /// <param name="name">The name of the state descriptor.</param>
    /// <exception cref="InvalidTypesException">If the type of the values is not
    /// supported.</exception>
    protected StateDescriptor(string name)
        : base(name) =>
        _serializer = new StateSerializerReference<T>(TypeExtractor.CreateElementTypeInfo<T>(GetType()));

    // ------------------------------------------------------------------------

    /// <summary>
    /// Returns the <see cref="TypeSerializer{T}"/> that can be used to serialize the value in the state.
    /// Note that the serializer may initialized lazily and is only guaranteed to exist after calling
    /// <see cref="InitializeSerializerUnlessSet(ExecutionConfig)"/>.
    /// </summary>
    /// <exception cref="InvalidOperationException">If the serializer has not been
    /// initialized.</exception>
    public override TypeSerializer<T> GetSerializer() => OriginalSerializer.Duplicate();

    internal TypeSerializer<T> OriginalSerializer => _serializer.Serializer;

    public override bool IsSerializerInitialized => _serializer.IsInitialized;

    /// <inheritdoc/>
    public override void InitializeSerializerUnlessSet(ExecutionConfig executionConfig) =>
        _serializer.InitializeUnlessSet(executionConfig);

    /// <inheritdoc/>
    [Internal]
    public override void InitializeSerializerUnlessSet(ISerializerFactory serializerFactory) =>
        _serializer.InitializeUnlessSet(serializerFactory);

    public override string ToString() =>
        GetType().Name.Split('`')[0] + "{name=" + Name + ", serializer=" + _serializer + "}";
}
