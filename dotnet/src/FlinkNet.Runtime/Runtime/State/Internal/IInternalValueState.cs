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
/// An <see cref="IValueState{T}"/> that tells whether it has a value.
///
/// <para>PORT NOTE: not in Java, where the value is null if there is none. In .NET, the default of its type
/// is returned then, which can also be a value, such as 0. The state of every state backend implements this
/// interface.</para>
/// </summary>
/// <typeparam name="T">The type of the value</typeparam>
public interface IInternalValueState<T> : IValueState<T>
{
    /// <summary>Gets the value, unlike <see cref="IValueState{T}.Value"/> also if it is the default of its
    /// type.</summary>
    /// <returns>whether there is a value.</returns>
    bool TryGetValue([MaybeNullWhen(false)] out T value);
}

/// <summary>
/// The peer to the <see cref="IValueState{T}"/> in the internal state type hierarchy.
///
/// <para>See <see cref="IInternalKvState{TKey, TNamespace, TValue}"/> for a description of the internal state
/// hierarchy.</para>
/// </summary>
/// <typeparam name="TKey">The type of key the state is associated to</typeparam>
/// <typeparam name="TNamespace">The type of the namespace</typeparam>
/// <typeparam name="T">The type of the value</typeparam>
public interface IInternalValueState<TKey, TNamespace, T>
    : IInternalKvState<TKey, TNamespace, T>, IInternalValueState<T>
{
}
