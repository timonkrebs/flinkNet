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

/// <summary>This interface contains methods for registering keyed state with a managed
/// store.</summary>
[PublicEvolving]
public interface IKeyedStateStore
{
    /// <summary>
    /// Gets a handle to the system's key/value state. The key/value state is only accessible if the
    /// function is executed on a KeyedStream. On each access, the state exposes the value for the key of
    /// the element currently processed by the function. Each function may have multiple partitioned
    /// states, addressed with different names.
    ///
    /// <para>Because the scope of each value is the key of the currently processed element, and the
    /// elements are distributed by the Flink runtime, the system can transparently scale out and
    /// redistribute the state and KeyedStream.</para>
    ///
    /// <para>The following code example shows how to implement a continuous counter that counts how many
    /// times elements of a certain key occur, and emits an updated count for that element on each
    /// occurrence.</para>
    ///
    /// <code><![CDATA[
    /// private IValueState<long?> _state;
    ///
    /// // when the function is opened
    /// _state = store.GetState(new ValueStateDescriptor<long?>("count"));
    ///
    /// // for each element
    /// long count = (_state.Value() ?? 0) + 1;
    /// _state.Update(count);
    /// ]]></code>
    /// </summary>
    /// <param name="stateProperties">The descriptor defining the properties of the stats.</param>
    /// <typeparam name="T">The type of value stored in the state.</typeparam>
    /// <returns>The partitioned state object.</returns>
    /// <exception cref="NotSupportedException">Thrown, if no partitioned state is available for the
    /// function (function is not part of a KeyedStream).</exception>
    [PublicEvolving]
    IValueState<T> GetState<T>(ValueStateDescriptor<T> stateProperties);

    /// <summary>
    /// Gets a handle to the system's key/value list state. This state is similar to the state accessed
    /// via <see cref="GetState{T}(ValueStateDescriptor{T})"/>, but is optimized for state that holds
    /// lists. One can adds elements to the list, or retrieve the list as a whole.
    ///
    /// <para>This state is only accessible if the function is executed on a KeyedStream.</para>
    ///
    /// <code><![CDATA[
    /// IListState<MyType> state = store.GetListState(new ListStateDescriptor<MyType>("myState"));
    ///
    /// if (value.IsDivider)
    /// {
    ///     foreach (MyType t in state.Get() ?? [])
    ///     {
    ///         collector.Collect(t);
    ///     }
    /// }
    /// else
    /// {
    ///     state.Add(value);
    /// }
    /// ]]></code>
    /// </summary>
    /// <param name="stateProperties">The descriptor defining the properties of the stats.</param>
    /// <typeparam name="T">The type of value stored in the state.</typeparam>
    /// <returns>The partitioned state object.</returns>
    /// <exception cref="NotSupportedException">Thrown, if no partitioned state is available for the
    /// function (function is not part of a KeyedStream).</exception>
    [PublicEvolving]
    IListState<T> GetListState<T>(ListStateDescriptor<T> stateProperties);

    /// <summary>
    /// Gets a handle to the system's key/value reducing state. This state is similar to the state
    /// accessed via <see cref="GetState{T}(ValueStateDescriptor{T})"/>, but is optimized for state that
    /// aggregates values.
    ///
    /// <para>This state is only accessible if the function is executed on a KeyedStream.</para>
    ///
    /// <code><![CDATA[
    /// IReducingState<long> state =
    ///     store.GetReducingState(new ReducingStateDescriptor<long>("sum", (a, b) => a + b));
    ///
    /// state.Add(value.Count);
    /// long sum = state.Get();
    /// ]]></code>
    /// </summary>
    /// <param name="stateProperties">The descriptor defining the properties of the stats.</param>
    /// <typeparam name="T">The type of value stored in the state.</typeparam>
    /// <returns>The partitioned state object.</returns>
    /// <exception cref="NotSupportedException">Thrown, if no partitioned state is available for the
    /// function (function is not part of a KeyedStream).</exception>
    [PublicEvolving]
    IReducingState<T> GetReducingState<T>(ReducingStateDescriptor<T> stateProperties);

    /// <summary>
    /// Gets a handle to the system's key/value aggregating state. This state is similar to the state
    /// accessed via <see cref="GetState{T}(ValueStateDescriptor{T})"/>, but is optimized for state that
    /// aggregates values with different types.
    ///
    /// <para>This state is only accessible if the function is executed on a KeyedStream.</para>
    ///
    /// <code><![CDATA[
    /// IAggregateFunction<MyType, long, long> aggregateFunction = ...;
    /// IAggregatingState<MyType, long> state = store.GetAggregatingState(
    ///     new AggregatingStateDescriptor<MyType, long, long>("sum", aggregateFunction));
    ///
    /// state.Add(value);
    /// long sum = state.Get();
    /// ]]></code>
    /// </summary>
    /// <param name="stateProperties">The descriptor defining the properties of the stats.</param>
    /// <typeparam name="TIn">The type of the values that are added to the state.</typeparam>
    /// <typeparam name="TAcc">The type of the accumulator (intermediate aggregation state).</typeparam>
    /// <typeparam name="TOut">The type of the values that are returned from the state.</typeparam>
    /// <returns>The partitioned state object.</returns>
    /// <exception cref="NotSupportedException">Thrown, if no partitioned state is available for the
    /// function (function is not part of a KeyedStream).</exception>
    [PublicEvolving]
    IAggregatingState<TIn, TOut> GetAggregatingState<TIn, TAcc, TOut>(
        AggregatingStateDescriptor<TIn, TAcc, TOut> stateProperties);

    /// <summary>
    /// Gets a handle to the system's key/value map state. This state is similar to the state accessed
    /// via <see cref="GetState{T}(ValueStateDescriptor{T})"/>, but is optimized for state that is
    /// composed of user-defined key-value pairs.
    ///
    /// <para>This state is only accessible if the function is executed on a KeyedStream.</para>
    ///
    /// <code><![CDATA[
    /// IMapState<string, long?> state =
    ///     store.GetMapState(new MapStateDescriptor<string, long?>("counts"));
    ///
    /// state.Put(value.Name, (state.Get(value.Name) ?? 0) + 1);
    /// ]]></code>
    /// </summary>
    /// <param name="stateProperties">The descriptor defining the properties of the stats.</param>
    /// <typeparam name="TKey">The type of the user keys stored in the state.</typeparam>
    /// <typeparam name="TValue">The type of the user values stored in the state.</typeparam>
    /// <returns>The partitioned state object.</returns>
    /// <exception cref="NotSupportedException">Thrown, if no partitioned state is available for the
    /// function (function is not part of a KeyedStream).</exception>
    [PublicEvolving]
    IMapState<TKey, TValue> GetMapState<TKey, TValue>(MapStateDescriptor<TKey, TValue> stateProperties)
        where TKey : notnull;

    // --------------------------
    // State V2 creation methods
    // --------------------------

    /// <summary>
    /// Gets a handle to the system's <see cref="V2.IValueState{T}"/>. The key/value state is only
    /// accessible if the function is executed on a KeyedStream. On each access, the state exposes the
    /// value for the key of the element currently processed by the function. Each function may have
    /// multiple partitioned states, addressed with different names.
    ///
    /// <para>Because the scope of each value is the key of the currently processed element, and the
    /// elements are distributed by the Flink runtime, the system can transparently scale out and
    /// redistribute the state and KeyedStream.</para>
    /// </summary>
    /// <param name="stateProperties">The descriptor defining the properties of the state.</param>
    /// <typeparam name="T">The type of value stored in the state.</typeparam>
    /// <returns>The partitioned state object.</returns>
    [Experimental]
    V2.IValueState<T> GetState<T>(V2.ValueStateDescriptor<T> stateProperties) =>
        GetValueState(stateProperties);

    /// <inheritdoc cref="GetState{T}(V2.ValueStateDescriptor{T})"/>
    [Experimental]
    V2.IValueState<T> GetValueState<T>(V2.ValueStateDescriptor<T> stateProperties);

    /// <summary>
    /// Gets a handle to the system's key / value list state. This state is optimized for state that holds
    /// lists. One can adds elements to the list, or retrieve the list as a whole. This state is only
    /// accessible if the function is executed on a KeyedStream.
    /// </summary>
    /// <param name="stateProperties">The descriptor defining the properties of the state.</param>
    /// <typeparam name="T">The type of value stored in the state.</typeparam>
    /// <returns>The partitioned state object.</returns>
    /// <exception cref="NotSupportedException">Thrown, if no partitioned state is available for the
    /// function (function is not part of a KeyedStream).</exception>
    [Experimental]
    V2.IListState<T> GetListState<T>(V2.ListStateDescriptor<T> stateProperties);

    /// <summary>
    /// Gets a handle to the system's key/value map state. This state is only accessible if the function
    /// is executed on a KeyedStream.
    /// </summary>
    /// <param name="stateProperties">The descriptor defining the properties of the state.</param>
    /// <typeparam name="TKey">The type of the user keys stored in the state.</typeparam>
    /// <typeparam name="TValue">The type of the user values stored in the state.</typeparam>
    /// <returns>The partitioned state object.</returns>
    /// <exception cref="NotSupportedException">Thrown, if no partitioned state is available for the
    /// function (function is not part of a KeyedStream).</exception>
    [Experimental]
    V2.IMapState<TKey, TValue> GetMapState<TKey, TValue>(
        V2.MapStateDescriptor<TKey, TValue> stateProperties)
        where TKey : notnull;

    /// <summary>
    /// Gets a handle to the system's key/value reducing state. This state is optimized for state that
    /// aggregates values.
    ///
    /// <para>This state is only accessible if the function is executed on a KeyedStream.</para>
    /// </summary>
    /// <param name="stateProperties">The descriptor defining the properties of the stats.</param>
    /// <typeparam name="T">The type of value stored in the state.</typeparam>
    /// <returns>The partitioned state object.</returns>
    /// <exception cref="NotSupportedException">Thrown, if no partitioned state is available for the
    /// function (function is not part of a KeyedStream).</exception>
    [Experimental]
    V2.IReducingState<T> GetReducingState<T>(V2.ReducingStateDescriptor<T> stateProperties);

    /// <summary>
    /// Gets a handle to the system's key/value aggregating state. This state is only accessible if the
    /// function is executed on a KeyedStream.
    /// </summary>
    /// <param name="stateProperties">The descriptor defining the properties of the stats.</param>
    /// <typeparam name="TIn">The type of the values that are added to the state.</typeparam>
    /// <typeparam name="TAcc">The type of the accumulator (intermediate aggregation state).</typeparam>
    /// <typeparam name="TOut">The type of the values that are returned from the state.</typeparam>
    /// <returns>The partitioned state object.</returns>
    /// <exception cref="NotSupportedException">Thrown, if no partitioned state is available for the
    /// function (function is not part of a KeyedStream).</exception>
    [Experimental]
    V2.IAggregatingState<TIn, TOut> GetAggregatingState<TIn, TAcc, TOut>(
        V2.AggregatingStateDescriptor<TIn, TAcc, TOut> stateProperties);

    /// <returns>fixed lower-case string identifying the type of the underlying state backend, e.g.
    /// rocksdb, hashmap, forst, batch.</returns>
    [Experimental]
    string GetBackendTypeIdentifier();
}
