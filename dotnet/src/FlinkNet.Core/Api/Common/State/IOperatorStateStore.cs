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

namespace FlinkNet.Api.Common.State;

/// <summary>This interface contains methods for registering operator state with a managed
/// store.</summary>
[PublicEvolving]
public interface IOperatorStateStore
{
    /// <summary>
    /// Creates (or restores) a <see cref="IBroadcastState{TKey, TValue}">broadcast state</see>. This type
    /// of state can only be created to store the state of a <c>BroadcastStream</c>. Each state is
    /// registered under a unique name. The provided serializer is used to de/serialize the state in case
    /// of checkpointing (snapshot/restore). The returned broadcast state has <c>key-value</c> format.
    ///
    /// <para><b>CAUTION: the user has to guarantee that all task instances store the same elements in
    /// this type of state.</b></para>
    ///
    /// <para>Each operator instance individually maintains and stores elements in the broadcast state.
    /// The fact that the incoming stream is a broadcast one guarantees that all instances see all the
    /// elements. Upon recovery or re-scaling, the same state is given to each of the instances. To avoid
    /// hotspots, each task reads its previous partition, and if there are more tasks (scale up), then
    /// the new instances read from the old instances in a round robin fashion. This is why each instance
    /// has to guarantee that it stores the same elements as the rest. If not, upon recovery or rescaling
    /// you may have unpredictable redistribution of the partitions, thus unpredictable results.</para>
    /// </summary>
    /// <param name="stateDescriptor">The descriptor for this state, providing a name, a serializer for
    /// the keys and one for the values.</param>
    /// <typeparam name="TKey">The type of the keys in the broadcast state.</typeparam>
    /// <typeparam name="TValue">The type of the values in the broadcast state.</typeparam>
    /// <returns>The Broadcast State</returns>
    IBroadcastState<TKey, TValue> GetBroadcastState<TKey, TValue>(
        MapStateDescriptor<TKey, TValue> stateDescriptor)
        where TKey : notnull;

    /// <summary>
    /// Creates (or restores) a list state. Each state is registered under a unique name. The provided
    /// serializer is used to de/serialize the state in case of checkpointing (snapshot/restore).
    ///
    /// <para>Note the semantic differences between an operator list state and a keyed list state (see
    /// <see cref="IKeyedStateStore.GetListState{T}(ListStateDescriptor{T})"/>). Under the context of
    /// operator state, the list is a collection of state items that are independent of each other and
    /// eligible for redistribution across operator instances in case of changed operator parallelism. In
    /// other words, these state items are the finest granularity at which non-keyed state can be
    /// redistributed, and should not be correlated with each other.</para>
    ///
    /// <para>The redistribution scheme of this list state upon operator rescaling is a round-robin
    /// pattern, such that the logical whole state (a concatenation of all the lists of state elements
    /// previously managed by each operator before the restore) is evenly divided into as many sublists as
    /// there are parallel operators.</para>
    /// </summary>
    /// <param name="stateDescriptor">The descriptor for this state, providing a name and
    /// serializer.</param>
    /// <typeparam name="T">The generic type of the state</typeparam>
    /// <returns>A list for all state partitions.</returns>
    IListState<T> GetListState<T>(ListStateDescriptor<T> stateDescriptor);

    /// <summary>
    /// Creates (or restores) a list state. Each state is registered under a unique name. The provided
    /// serializer is used to de/serialize the state in case of checkpointing (snapshot/restore).
    ///
    /// <para>Note the semantic differences between an operator list state and a keyed list state (see
    /// <see cref="IKeyedStateStore.GetListState{T}(ListStateDescriptor{T})"/>). Under the context of
    /// operator state, the list is a collection of state items that are independent of each other and
    /// eligible for redistribution across operator instances in case of changed operator parallelism. In
    /// other words, these state items are the finest granularity at which non-keyed state can be
    /// redistributed, and should not be correlated with each other.</para>
    ///
    /// <para>The redistribution scheme of this list state upon operator rescaling is a broadcast pattern,
    /// such that the logical whole state (a concatenation of all the lists of state elements previously
    /// managed by each operator before the restore) is restored to all parallel operators so that each of
    /// them will get the union of all state items before the restore.</para>
    /// </summary>
    /// <param name="stateDescriptor">The descriptor for this state, providing a name and
    /// serializer.</param>
    /// <typeparam name="T">The generic type of the state</typeparam>
    /// <returns>A list for all state partitions.</returns>
    IListState<T> GetUnionListState<T>(ListStateDescriptor<T> stateDescriptor);

    /// <inheritdoc cref="GetBroadcastState{TKey, TValue}(MapStateDescriptor{TKey, TValue})"/>
    [Experimental]
    IBroadcastState<TKey, TValue> GetBroadcastState<TKey, TValue>(
        V2.MapStateDescriptor<TKey, TValue> stateDescriptor)
        where TKey : notnull;

    /// <inheritdoc cref="GetListState{T}(ListStateDescriptor{T})"/>
    [Experimental]
    V2.IListState<T> GetListState<T>(V2.ListStateDescriptor<T> stateDescriptor);

    /// <inheritdoc cref="GetUnionListState{T}(ListStateDescriptor{T})"/>
    [Experimental]
    V2.IListState<T> GetUnionListState<T>(V2.ListStateDescriptor<T> stateDescriptor);

    /// <summary>Returns a set with the names of all currently registered states.</summary>
    /// <returns>set of names for all registered states.</returns>
    ISet<string> GetRegisteredStateNames();

    /// <summary>Returns a set with the names of all currently registered broadcast states.</summary>
    /// <returns>set of names for all registered broadcast states.</returns>
    ISet<string> GetRegisteredBroadcastStateNames();
}
