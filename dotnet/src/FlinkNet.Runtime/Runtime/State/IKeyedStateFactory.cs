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

using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Runtime.State.Internal;

namespace FlinkNet.Runtime.State;

/// <summary>This factory produces concrete internal state objects.</summary>
/// <typeparam name="TKey">The type of the key.</typeparam>
public interface IKeyedStateFactory<TKey>
{
    /// <summary>
    /// Creates or updates internal state and returns a new
    /// <see cref="IInternalKvState{TKey, TNamespace, TValue}"/>.
    ///
    /// <para>PORT NOTE: Java returns whatever type the caller expects, without a check.</para>
    /// </summary>
    /// <param name="namespaceSerializer">the serializer for the state namespace.</param>
    /// <param name="stateDesc">The <see cref="StateDescriptor"/> that contains the name of the state.</param>
    /// <param name="snapshotTransformFactory">factory of state snapshot transformer, of the type
    /// <see cref="IStateSnapshotTransformFactory{T}"/> for the values of the state, or for the elements of a
    /// list or the values of a map. Null if nothing should be transformed.</param>
    /// <typeparam name="TNamespace">The type of the namespace.</typeparam>
    /// <typeparam name="TState">The type of the public API state.</typeparam>
    /// <typeparam name="TValue">The type of the stored state value.</typeparam>
    /// <returns>the state, which also implements <typeparamref name="TState"/>.</returns>
    IInternalKvState<TKey, TNamespace, TValue> CreateOrUpdateInternalState<TNamespace, TState, TValue>(
        TypeSerializer<TNamespace> namespaceSerializer,
        StateDescriptor<TState, TValue> stateDesc,
        IStateSnapshotTransformFactory? snapshotTransformFactory = null)
        where TState : IState;
}
