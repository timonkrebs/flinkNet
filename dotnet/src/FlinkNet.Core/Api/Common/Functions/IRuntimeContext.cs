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
using FlinkNet.Api.Common.Accumulators;
using FlinkNet.Api.Common.Cache;
using FlinkNet.Api.Common.ExternalResource;
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Metrics.Groups;

namespace FlinkNet.Api.Common.Functions;

/// <summary>
/// A RuntimeContext contains information about the context in which functions are executed. Each parallel
/// instance of the function will have a context through which it can access static contextual information
/// (such as the current parallelism) and other constructs like accumulators and state.
///
/// <para>A function can, during runtime, obtain the RuntimeContext via
/// <see cref="AbstractRichFunction.RuntimeContext"/>.</para>
///
/// <para>PORT NOTE: Java's methods for broadcast variables are left out, since only the old batch API had
/// them. The methods for the class loader are left out as well, because .NET loads the code of a job
/// differently.</para>
/// </summary>
[Public]
public interface IRuntimeContext
{
    /// <summary>Returns the metric group for this parallel subtask.</summary>
    [PublicEvolving]
    IOperatorMetricGroup GetMetricGroup();

    /// <summary>Create a serializer for a given type.</summary>
    /// <param name="typeInformation">the type information of the object to be serialized</param>
    /// <returns>the serializer for the given type</returns>
    [PublicEvolving]
    TypeSerializer<T> CreateSerializer<T>(TypeInformation<T> typeInformation);

    /// <summary>Get global job parameters.</summary>
    [PublicEvolving]
    IReadOnlyDictionary<string, string> GetGlobalJobParameters();

    /// <summary>Whether object reuse is enabled.</summary>
    [PublicEvolving]
    bool IsObjectReuseEnabled { get; }

    // ------------------------------------------------------------------------

    /// <summary>Add this accumulator. Throws an exception if the accumulator already exists in the same
    /// Task. Note that the Accumulator name must have an unique name across the Flink job. Otherwise you
    /// will get an error when incompatible accumulators from different Tasks are combined at the JobManager
    /// upon job completion.</summary>
    /// <exception cref="NotSupportedException">Thrown if the accumulator already exists.</exception>
    void AddAccumulator<TValue, TResult>(string name, IAccumulator<TValue, TResult> accumulator);

    /// <summary>Get an existing accumulator object. The accumulator must have been added previously in this
    /// local runtime context.</summary>
    /// <returns>The accumulator, or null if it does not exist.</returns>
    /// <exception cref="InvalidCastException">Thrown if the accumulator has other types.</exception>
    IAccumulator<TValue, TResult>? GetAccumulator<TValue, TResult>(string name);

    /// <summary>Convenience function to create a counter object for integers.</summary>
    [PublicEvolving]
    IntCounter GetIntCounter(string name);

    /// <summary>Convenience function to create a counter object for longs.</summary>
    [PublicEvolving]
    LongCounter GetLongCounter(string name);

    /// <summary>Convenience function to create a counter object for doubles.</summary>
    [PublicEvolving]
    DoubleCounter GetDoubleCounter(string name);

    /// <summary>Convenience function to create a counter object for histograms.</summary>
    [PublicEvolving]
    Histogram GetHistogram(string name);

    /// <summary>Get the specific external resource information by the resourceName.</summary>
    /// <param name="resourceName">of the required external resource</param>
    /// <returns>information set of the external resource identified by the resourceName</returns>
    [PublicEvolving]
    IReadOnlySet<IExternalResourceInfo> GetExternalResourceInfos(string resourceName);

    // ------------------------------------------------------------------------

    /// <summary>Returns the <see cref="DistributedCache"/> to get the local temporary file copies of files
    /// otherwise not locally accessible.</summary>
    /// <returns>The distributed cache of the worker executing this instance.</returns>
    DistributedCache GetDistributedCache();

    // ------------------------------------------------------------------------
    //  Methods for accessing state
    // ------------------------------------------------------------------------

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
    /// public class CountPerKey : RichMapFunction<MyType, Tuple2<MyType, long>>
    /// {
    ///     private IValueState<long?> _state = null!;
    ///
    ///     public override void Open(IOpenContext openContext) =>
    ///         _state = RuntimeContext.GetState(new ValueStateDescriptor<long?>("count"));
    ///
    ///     public override Tuple2<MyType, long> Map(MyType value)
    ///     {
    ///         long count = (_state.Value() ?? 0) + 1;
    ///         _state.Update(count);
    ///         return Tuple2.Of(value, count);
    ///     }
    /// }
    ///
    /// DataStream<MyType> stream = ...;
    /// stream.KeyBy("Id").Map(new CountPerKey());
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
    /// lists. One can add elements to the list, or retrieve the list as a whole.
    ///
    /// <para>This state is only accessible if the function is executed on a KeyedStream.</para>
    ///
    /// <code><![CDATA[
    /// public class CollectUntilDivider : RichFlatMapFunction<MyType, MyType>
    /// {
    ///     private IListState<MyType> _state = null!;
    ///
    ///     public override void Open(IOpenContext openContext) =>
    ///         _state = RuntimeContext.GetListState(new ListStateDescriptor<MyType>("myState"));
    ///
    ///     public override void FlatMap(MyType value, ICollector<MyType> output)
    ///     {
    ///         if (value.IsDivider)
    ///         {
    ///             foreach (MyType t in _state.Get() ?? [])
    ///             {
    ///                 output.Collect(t);
    ///             }
    ///         }
    ///         else
    ///         {
    ///             _state.Add(value);
    ///         }
    ///     }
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
    /// public class SumPerKey : RichMapFunction<MyType, Tuple2<MyType, long>>
    /// {
    ///     private IReducingState<long> _state = null!;
    ///
    ///     public override void Open(IOpenContext openContext) =>
    ///         _state = RuntimeContext.GetReducingState(
    ///             new ReducingStateDescriptor<long>("sum", (a, b) => a + b));
    ///
    ///     public override Tuple2<MyType, long> Map(MyType value)
    ///     {
    ///         _state.Add(value.Count);
    ///         return Tuple2.Of(value, _state.Get());
    ///     }
    /// }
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
    /// public class SumPerKey(IAggregateFunction<MyType, long, long> aggregateFunction)
    ///     : RichMapFunction<MyType, Tuple2<MyType, long>>
    /// {
    ///     private IAggregatingState<MyType, long> _state = null!;
    ///
    ///     public override void Open(IOpenContext openContext) =>
    ///         _state = RuntimeContext.GetAggregatingState(
    ///             new AggregatingStateDescriptor<MyType, long, long>("sum", aggregateFunction));
    ///
    ///     public override Tuple2<MyType, long> Map(MyType value)
    ///     {
    ///         _state.Add(value);
    ///         return Tuple2.Of(value, _state.Get());
    ///     }
    /// }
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
    /// composed of user-defined key-value pairs
    ///
    /// <para>This state is only accessible if the function is executed on a KeyedStream.</para>
    ///
    /// <code><![CDATA[
    /// public class CountNames : RichMapFunction<MyType, Tuple2<MyType, long>>
    /// {
    ///     private IMapState<string, long?> _state = null!;
    ///
    ///     public override void Open(IOpenContext openContext) =>
    ///         _state = RuntimeContext.GetMapState(new MapStateDescriptor<string, long?>("counts"));
    ///
    ///     public override Tuple2<MyType, long> Map(MyType value)
    ///     {
    ///         long count = (_state.Get(value.Name) ?? 0) + 1;
    ///         _state.Put(value.Name, count);
    ///         return Tuple2.Of(value, count);
    ///     }
    /// }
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

    // ------------------------------------------------------------------------
    //  Methods for accessing state V2
    // ------------------------------------------------------------------------

    /// <summary>
    /// Gets a handle to the system's key/value state. The key/value state is only accessible if the
    /// function is executed on a KeyedStream. On each access, the state exposes the value for the key of
    /// the element currently processed by the function. Each function may have multiple partitioned
    /// states, addressed with different names.
    ///
    /// <para>Because the scope of each value is the key of the currently processed element, and the
    /// elements are distributed by the Flink runtime, the system can transparently scale out and
    /// redistribute the state and KeyedStream.</para>
    /// </summary>
    /// <param name="stateProperties">The descriptor defining the properties of the stats.</param>
    /// <typeparam name="T">The type of value stored in the state.</typeparam>
    /// <returns>The partitioned state object.</returns>
    /// <exception cref="NotSupportedException">Thrown, if no partitioned state is available for the
    /// function (function is not part of a KeyedStream).</exception>
    [Experimental]
    State.V2.IValueState<T> GetState<T>(State.V2.ValueStateDescriptor<T> stateProperties);

    /// <summary>
    /// Gets a handle to the system's key/value list state. This state is similar to the state accessed
    /// via <see cref="GetState{T}(State.V2.ValueStateDescriptor{T})"/>, but is optimized for state that
    /// holds lists. One can add elements to the list, or retrieve the list as a whole.
    /// </summary>
    /// <param name="stateProperties">The descriptor defining the properties of the stats.</param>
    /// <typeparam name="T">The type of value stored in the state.</typeparam>
    /// <returns>The partitioned state object.</returns>
    /// <exception cref="NotSupportedException">Thrown, if no partitioned state is available for the
    /// function (function is not part of a KeyedStream).</exception>
    [Experimental]
    State.V2.IListState<T> GetListState<T>(State.V2.ListStateDescriptor<T> stateProperties);

    /// <summary>
    /// Gets a handle to the system's key/value reducing state. This state is similar to the state
    /// accessed via <see cref="GetState{T}(State.V2.ValueStateDescriptor{T})"/>, but is optimized for
    /// state that aggregates values.
    /// </summary>
    /// <param name="stateProperties">The descriptor defining the properties of the stats.</param>
    /// <typeparam name="T">The type of value stored in the state.</typeparam>
    /// <returns>The partitioned state object.</returns>
    /// <exception cref="NotSupportedException">Thrown, if no partitioned state is available for the
    /// function (function is not part of a KeyedStream).</exception>
    [Experimental]
    State.V2.IReducingState<T> GetReducingState<T>(State.V2.ReducingStateDescriptor<T> stateProperties);

    /// <summary>
    /// Gets a handle to the system's key/value aggregating state. This state is similar to the state
    /// accessed via <see cref="GetState{T}(State.V2.ValueStateDescriptor{T})"/>, but is optimized for
    /// state that aggregates values with different types.
    /// </summary>
    /// <param name="stateProperties">The descriptor defining the properties of the stats.</param>
    /// <typeparam name="TIn">The type of the values that are added to the state.</typeparam>
    /// <typeparam name="TAcc">The type of the accumulator (intermediate aggregation state).</typeparam>
    /// <typeparam name="TOut">The type of the values that are returned from the state.</typeparam>
    /// <returns>The partitioned state object.</returns>
    /// <exception cref="NotSupportedException">Thrown, if no partitioned state is available for the
    /// function (function is not part of a KeyedStream).</exception>
    [Experimental]
    State.V2.IAggregatingState<TIn, TOut> GetAggregatingState<TIn, TAcc, TOut>(
        State.V2.AggregatingStateDescriptor<TIn, TAcc, TOut> stateProperties);

    /// <summary>
    /// Gets a handle to the system's key/value map state. This state is similar to the state accessed
    /// via <see cref="GetState{T}(State.V2.ValueStateDescriptor{T})"/>, but is optimized for state that is
    /// composed of user-defined key-value pairs
    /// </summary>
    /// <param name="stateProperties">The descriptor defining the properties of the stats.</param>
    /// <typeparam name="TKey">The type of the user keys stored in the state.</typeparam>
    /// <typeparam name="TValue">The type of the user values stored in the state.</typeparam>
    /// <returns>The partitioned state object.</returns>
    /// <exception cref="NotSupportedException">Thrown, if no partitioned state is available for the
    /// function (function is not part of a KeyedStream).</exception>
    [Experimental]
    State.V2.IMapState<TKey, TValue> GetMapState<TKey, TValue>(
        State.V2.MapStateDescriptor<TKey, TValue> stateProperties)
        where TKey : notnull;

    /// <summary>Get the meta information of current job.</summary>
    [PublicEvolving]
    IJobInfo GetJobInfo();

    /// <summary>Get the meta information of current task.</summary>
    [PublicEvolving]
    ITaskInfo GetTaskInfo();

    /// <summary>
    /// Is cancelled as soon as the task of the function is cancelled or has failed. A function should pass it
    /// on to everything that can take a long time, such as a request to a database or a service, so that this
    /// ends right away:
    ///
    /// <code><![CDATA[
    /// public override User Map(string id) =>
    ///     _client.GetFromJsonAsync<User>(id, RuntimeContext.CancellationToken).GetAwaiter().GetResult();
    /// ]]></code>
    ///
    /// <para>A function that calculates for a long time can call
    /// <see cref="System.Threading.CancellationToken.ThrowIfCancellationRequested"/> from time to time. In
    /// <see cref="IRichFunction.Close"/>, the token may already be cancelled. It is not cancelled if the task
    /// finishes normally.</para>
    ///
    /// <para>PORT NOTE: Java's <c>RuntimeContext</c> has no such token. As in Java, the thread of a cancelled
    /// task is interrupted, which ends most kinds of waiting, but neither a calculation nor reading from a
    /// network connection. If the function does not return within
    /// <see cref="FlinkNet.Configuration.TaskManagerOptions.TaskCancellationTimeout"/>, Flink ends the whole
    /// process, including all other tasks that run in it.</para>
    /// </summary>
    [PublicEvolving]
    CancellationToken CancellationToken { get; }
}
