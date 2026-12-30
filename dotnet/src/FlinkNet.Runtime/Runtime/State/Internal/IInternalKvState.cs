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

namespace FlinkNet.Runtime.State.Internal;

/// <summary>
/// The <see cref="IInternalKvState{TKey, TNamespace, TValue}"/> is the root of the internal state type
/// hierarchy, similar to the <see cref="IState"/> being the root of the public API state hierarchy.
///
/// <para>The internal state classes give access to the namespace getters and setters and access to additional
/// functionality, like raw value access or state merging.</para>
///
/// <para>The public API state hierarchy is intended to be programmed against by Flink applications. The
/// internal state hierarchy holds all the auxiliary methods that are used by the runtime and not intended to
/// be used by user applications. These internal methods are considered of limited use to users and only
/// confusing, and are usually not regarded as stable across releases.</para>
///
/// <para>Each specific type in the internal state hierarchy extends the type from the public state
/// hierarchy:</para>
///
/// <code>
///             State
///               |
///               +-------------------InternalKvState
///               |                         |
///          MergingState                   |
///               |                         |
///               +-----------------InternalMergingState
///               |                         |
///      +--------+------+                  |
///      |               |                  |
/// ReducingState    ListState        +-----+-----------------+
///      |               |            |                       |
///      +-----------+   +-----------   -----------------InternalListState
///                  |                |
///                  +---------InternalReducingState
/// </code>
///
/// <para>PORT NOTE: <c>getSerializedValue</c> follows with queryable state, which is the only one to use
/// it.</para>
/// </summary>
/// <typeparam name="TKey">The type of key the state is associated to</typeparam>
/// <typeparam name="TNamespace">The type of the namespace</typeparam>
/// <typeparam name="TValue">The type of values kept internally in state</typeparam>
public interface IInternalKvState<TKey, TNamespace, TValue> : IState
{
    /// <summary>The <see cref="TypeSerializer{T}"/> for the type of key this state is associated
    /// to.</summary>
    TypeSerializer<TKey> KeySerializer { get; }

    /// <summary>The <see cref="TypeSerializer{T}"/> for the type of namespace this state is associated
    /// to.</summary>
    TypeSerializer<TNamespace> NamespaceSerializer { get; }

    /// <summary>The <see cref="TypeSerializer{T}"/> for the type of value this state holds.</summary>
    TypeSerializer<TValue> ValueSerializer { get; }

    /// <summary>Sets the current namespace, which will be used when using the state access methods.</summary>
    /// <param name="ns">The namespace.</param>
    void SetCurrentNamespace(TNamespace ns);

    /// <summary>Get global visitor of state entries.</summary>
    /// <param name="recommendedMaxNumberOfReturnedRecords">hint to the visitor not to exceed this number of
    /// returned records per call of
    /// <see cref="IStateIncrementalVisitor{TKey, TNamespace, TState}.NextEntries"/>, it can still be exceeded
    /// by some smaller constant.</param>
    /// <returns>global iterator over state entries</returns>
    IStateIncrementalVisitor<TKey, TNamespace, TValue> GetStateIncrementalVisitor(
        int recommendedMaxNumberOfReturnedRecords);
}
