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

using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.State;
using FlinkNet.Util;
using V2 = FlinkNet.Api.Common.State.V2;

namespace FlinkNet.Runtime.State;

/// <summary>
/// Default implementation of <see cref="IKeyedStateStore"/> that currently forwards state registration to a
/// state backend.
///
/// <para>PORT NOTE: the state of <c>FlinkNet.Api.Common.State.V2</c> is not supported yet, since the state
/// backends that can access it asynchronously are missing.</para>
/// </summary>
public class DefaultKeyedStateStore : IKeyedStateStore
{
    protected readonly IKeyedStateBackend KeyedStateBackend;

    protected readonly ISerializerFactory SerializerFactory;

    /// <param name="keyedStateBackend">The state backend that holds the state.</param>
    /// <param name="serializerFactory">Creates the serializers of descriptors that only contain a
    /// type.</param>
    public DefaultKeyedStateStore(IKeyedStateBackend keyedStateBackend, ISerializerFactory serializerFactory)
    {
        ArgumentNullException.ThrowIfNull(keyedStateBackend);
        ArgumentNullException.ThrowIfNull(serializerFactory);
        KeyedStateBackend = keyedStateBackend;
        SerializerFactory = serializerFactory;
    }

    /// <inheritdoc/>
    public IValueState<T> GetState<T>(ValueStateDescriptor<T> stateProperties) =>
        GetInitializedState<IValueState<T>, T>(stateProperties);

    /// <inheritdoc/>
    public IListState<T> GetListState<T>(ListStateDescriptor<T> stateProperties) =>
        new UserFacingListState<T>(GetInitializedState<IListState<T>, IList<T>>(stateProperties));

    /// <inheritdoc/>
    public IReducingState<T> GetReducingState<T>(ReducingStateDescriptor<T> stateProperties) =>
        GetInitializedState<IReducingState<T>, T>(stateProperties);

    /// <inheritdoc/>
    public IAggregatingState<TIn, TOut> GetAggregatingState<TIn, TAcc, TOut>(
        AggregatingStateDescriptor<TIn, TAcc, TOut> stateProperties) =>
        GetInitializedState<IAggregatingState<TIn, TOut>, TAcc>(stateProperties);

    /// <inheritdoc/>
    public IMapState<TKey, TValue> GetMapState<TKey, TValue>(MapStateDescriptor<TKey, TValue> stateProperties)
        where TKey : notnull =>
        GetInitializedState<IMapState<TKey, TValue>, IDictionary<TKey, TValue>>(stateProperties);

    private TState GetInitializedState<TState, TValue>(StateDescriptor<TState, TValue> stateProperties)
        where TState : IState
    {
        ArgumentNullException.ThrowIfNull(stateProperties);
        try
        {
            stateProperties.InitializeSerializerUnlessSet(SerializerFactory);
            return GetPartitionedState(stateProperties);
        }
        catch (Exception e)
        {
            throw new FlinkRuntimeException("Error while getting state", e);
        }
    }

    protected virtual TState GetPartitionedState<TState, TValue>(
        StateDescriptor<TState, TValue> stateDescriptor)
        where TState : IState =>
        KeyedStateBackend.GetPartitionedState(
            VoidNamespace.Instance, VoidNamespaceSerializer.Instance, stateDescriptor);

    /// <inheritdoc/>
    public V2.IValueState<T> GetValueState<T>(V2.ValueStateDescriptor<T> stateProperties) =>
        throw NewAsyncStateNotSupportedException();

    /// <inheritdoc/>
    public V2.IListState<T> GetListState<T>(V2.ListStateDescriptor<T> stateProperties) =>
        throw NewAsyncStateNotSupportedException();

    /// <inheritdoc/>
    public V2.IMapState<TKey, TValue> GetMapState<TKey, TValue>(
        V2.MapStateDescriptor<TKey, TValue> stateProperties)
        where TKey : notnull => throw NewAsyncStateNotSupportedException();

    /// <inheritdoc/>
    public V2.IReducingState<T> GetReducingState<T>(V2.ReducingStateDescriptor<T> stateProperties) =>
        throw NewAsyncStateNotSupportedException();

    /// <inheritdoc/>
    public V2.IAggregatingState<TIn, TOut> GetAggregatingState<TIn, TAcc, TOut>(
        V2.AggregatingStateDescriptor<TIn, TAcc, TOut> stateProperties) =>
        throw NewAsyncStateNotSupportedException();

    /// <inheritdoc/>
    public string GetBackendTypeIdentifier() => KeyedStateBackend.BackendTypeIdentifier;

    internal static NotSupportedException NewAsyncStateNotSupportedException() =>
        new("Asynchronous state is not supported yet. Please use a state descriptor of the namespace"
            + $" '{typeof(StateDescriptor).Namespace}'.");
}
