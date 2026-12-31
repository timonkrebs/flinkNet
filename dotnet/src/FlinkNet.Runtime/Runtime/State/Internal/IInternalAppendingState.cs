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

using System.Diagnostics.CodeAnalysis;
using FlinkNet.Api.Common.State;

namespace FlinkNet.Runtime.State.Internal;

/// <summary>
/// The peer to the <see cref="IAppendingState{TIn, TOut}"/> in the internal state type hierarchy.
///
/// <para>See <see cref="IInternalKvState{TKey, TNamespace, TValue}"/> for a description of the internal state
/// hierarchy.</para>
/// </summary>
/// <typeparam name="TKey">The type of key the state is associated to</typeparam>
/// <typeparam name="TNamespace">The type of the namespace</typeparam>
/// <typeparam name="TIn">The type of elements added to the state</typeparam>
/// <typeparam name="TValue">The type of elements in the state</typeparam>
/// <typeparam name="TOut">The type of the resulting element in the state</typeparam>
public interface IInternalAppendingState<TKey, TNamespace, TIn, TValue, TOut>
    : IInternalKvState<TKey, TNamespace, TValue>, IAppendingState<TIn, TOut>
{
    /// <summary>
    /// Gets the internally stored value.
    ///
    /// <para>PORT NOTE: Java's <c>getInternal</c> returns null if there is none.</para>
    /// </summary>
    /// <returns>whether there is a value.</returns>
    bool TryGetInternal([MaybeNullWhen(false)] out TValue value);

    /// <summary>Update internally stored value.</summary>
    /// <param name="valueToStore">new value to store.</param>
    void UpdateInternal(TValue valueToStore);
}
