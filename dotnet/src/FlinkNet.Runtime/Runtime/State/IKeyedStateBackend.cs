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
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Streaming.Api.Operators;

namespace FlinkNet.Runtime.State;

/// <summary>
/// Any <see cref="IKeyedStateBackend{TKey}"/>.
///
/// <para>PORT NOTE: stands in for Java's <c>KeyedStateBackend&lt;?&gt;</c>.</para>
/// </summary>
public interface IKeyedStateBackend : IPriorityQueueSetFactory, IDisposable
{
    /// <summary>The current key, or null if there is none.</summary>
    object? UntypedCurrentKey { get; }

    /// <summary>Sets the current key that is used for partitioned state.</summary>
    /// <param name="newKey">The new current key. It has to be of the type of keys of this backend.</param>
    void SetUntypedCurrentKey(object newKey);

    /// <summary>Creates or retrieves a keyed state backed by this state backend.</summary>
    /// <param name="namespaceSerializer">The serializer used for the namespace type of the state</param>
    /// <param name="stateDescriptor">The identifier for the state. This contains name and the serializer of
    /// the state.</param>
    /// <typeparam name="TNamespace">The type of the namespace.</typeparam>
    /// <typeparam name="TState">The type of the state.</typeparam>
    /// <typeparam name="TValue">The type of the values in the state.</typeparam>
    /// <returns>A new key/value state backed by this backend.</returns>
    TState GetOrCreateKeyedState<TNamespace, TState, TValue>(
        TypeSerializer<TNamespace> namespaceSerializer, StateDescriptor<TState, TValue> stateDescriptor)
        where TState : IState;

    /// <summary>
    /// Creates or retrieves a partitioned state backed by this state backend.
    ///
    /// <para>TODO: NOTE: This method does a lot of work caching / retrieving states just to update the
    /// namespace. This method should be removed for the sake of namespaces being lazily fetched from the
    /// keyed state backend, or being set on the state directly.</para>
    /// </summary>
    /// <param name="ns">The namespace.</param>
    /// <param name="namespaceSerializer">The serializer used for the namespace type of the state</param>
    /// <param name="stateDescriptor">The identifier for the state. This contains name and the serializer of
    /// the state.</param>
    /// <typeparam name="TNamespace">The type of the namespace.</typeparam>
    /// <typeparam name="TState">The type of the state.</typeparam>
    /// <typeparam name="TValue">The type of the values in the state.</typeparam>
    /// <returns>A new key/value state backed by this backend.</returns>
    TState GetPartitionedState<TNamespace, TState, TValue>(
        TNamespace ns,
        TypeSerializer<TNamespace> namespaceSerializer,
        StateDescriptor<TState, TValue> stateDescriptor)
        where TState : IState;

    /// <summary>
    /// Whether it's safe to reuse key-values from the state-backend, e.g for the purpose of optimization.
    ///
    /// <para>NOTE: this method should not be used to check for <see cref="IInternalPriorityQueue{T}"/>, as
    /// the priority queue could be stored on different locations, e.g RocksDB state-backend could store that
    /// on JVM heap if configuring HEAP as the time-service factory.</para>
    /// </summary>
    bool IsSafeToReuseKVState => false;

    /// <summary>fixed lower-case string identifying the type of the underlying state backend, e.g. rocksdb,
    /// hashmap, forst, batch.</summary>
    [Experimental]
    string BackendTypeIdentifier { get; }
}

/// <summary>A keyed state backend provides methods for managing keyed state.</summary>
/// <typeparam name="TKey">The key by which state is keyed.</typeparam>
public interface IKeyedStateBackend<TKey> : IKeyedStateBackend, IKeyedStateFactory<TKey>, IKeyContext<TKey>
{
    object? IKeyedStateBackend.UntypedCurrentKey => HasCurrentKey ? CurrentKey : null;

    void IKeyedStateBackend.SetUntypedCurrentKey(object newKey) => SetCurrentKey((TKey)newKey);

    /// <summary>Act as a fast path for <see cref="IKeyContext{TKey}.SetCurrentKey"/> when the key group is
    /// known.</summary>
    void SetCurrentKeyAndKeyGroup(TKey newKey, int newKeyGroupIndex);

    /// <summary>Serializer of the key.</summary>
    TypeSerializer<TKey> KeySerializer { get; }

    /// <summary>Applies the provided <see cref="IKeyedStateFunction{TKey, TState}"/> to the state with the
    /// provided <see cref="StateDescriptor"/> of all the currently active keys.</summary>
    /// <param name="ns">the namespace of the state.</param>
    /// <param name="namespaceSerializer">the serializer for the namespace.</param>
    /// <param name="stateDescriptor">the descriptor of the state to which the function is going to be
    /// applied.</param>
    /// <param name="function">the function to be applied to the keyed state.</param>
    /// <typeparam name="TNamespace">The type of the namespace.</typeparam>
    /// <typeparam name="TState">The type of the state.</typeparam>
    /// <typeparam name="TValue">The type of the values in the state.</typeparam>
    void ApplyToAllKeys<TNamespace, TState, TValue>(
        TNamespace ns,
        TypeSerializer<TNamespace> namespaceSerializer,
        StateDescriptor<TState, TValue> stateDescriptor,
        IKeyedStateFunction<TKey, TState> function)
        where TState : IState;

    /// <summary>All keys for the given state and namespace. Modifications to the state during iterating over
    /// its keys are not supported.</summary>
    /// <param name="state">State variable for which existing keys will be returned.</param>
    /// <param name="ns">Namespace for which existing keys will be returned.</param>
    IEnumerable<TKey> GetKeys<TNamespace>(string state, TNamespace ns);

    /// <summary>All keys for the multiple states and a given namespace. Modifications to the states during
    /// iterating over its keys are not supported.</summary>
    /// <param name="states">State variables for which existing keys will be returned.</param>
    /// <param name="ns">Namespace for which existing keys will be returned.</param>
    IEnumerable<TKey> GetKeys<TNamespace>(IReadOnlyList<string> states, TNamespace ns);

    /// <summary>All keys for the given state and namespace. Modifications to the state during iterating over
    /// it keys are not supported. Implementations go not make any ordering guarantees about the returned
    /// tupes. Two records with the same key or namespace may not be returned near each other in the
    /// stream.</summary>
    /// <param name="state">State variable for which existing keys will be returned.</param>
    IEnumerable<(TKey Key, TNamespace Namespace)> GetKeysAndNamespaces<TNamespace>(string state);

    /// <summary>State backend will call <see cref="IKeySelectionListener{TKey}.KeySelected"/> when key
    /// context is switched if supported.</summary>
    void RegisterKeySelectionListener(IKeySelectionListener<TKey> listener);

    /// <summary>Stop calling listener registered in <see cref="RegisterKeySelectionListener"/>.</summary>
    /// <returns>true iff listener was registered before.</returns>
    bool DeregisterKeySelectionListener(IKeySelectionListener<TKey> listener);
}

/// <summary>
/// Listener is given a callback when <see cref="IKeyContext{TKey}.SetCurrentKey"/> is called on an
/// <see cref="IKeyedStateBackend{TKey}"/> (key context changes).
///
/// <para>In Java, this is <c>KeyedStateBackend.KeySelectionListener</c>.</para>
/// </summary>
/// <typeparam name="TKey">The type of key.</typeparam>
public interface IKeySelectionListener<in TKey>
{
    /// <summary>Callback when key context is switched.</summary>
    void KeySelected(TKey newKey);
}
