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
using FlinkNet.Runtime.State;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Api.Functions.Co;

/// <summary>
/// A function to be applied to a <c>BroadcastConnectedStream</c> that connects a <c>BroadcastStream</c>, i.e.
/// a stream with broadcast state, with a <c>KeyedStream</c>.
///
/// <para>The stream with the broadcast state can be created using the
/// <c>keyedStream.Broadcast(MapStateDescriptor)</c> method.</para>
///
/// <para>The user has to implement two methods:</para>
/// <list type="number">
/// <item><description>the <see cref="ProcessBroadcastElement"/> which will be applied to each element in the
/// broadcast side</description></item>
/// <item><description>and the <see cref="ProcessElement"/> which will be applied to the non-broadcasted/keyed
/// side.</description></item>
/// </list>
///
/// <para>The <c>ProcessBroadcastElement()</c> takes as an argument (among others) a context that allows it to
/// read/write to the broadcast state and also apply a transformation to all (local) keyed states, while the
/// <c>ProcessElement()</c> has read-only access to the broadcast state, but can read/write to the keyed state
/// and register timers.</para>
/// </summary>
/// <typeparam name="TKey">The key type of the input keyed stream.</typeparam>
/// <typeparam name="TIn1">The input type of the keyed (non-broadcast) side.</typeparam>
/// <typeparam name="TIn2">The input type of the broadcast side.</typeparam>
/// <typeparam name="TOut">The output type of the operator.</typeparam>
[PublicEvolving]
public abstract class KeyedBroadcastProcessFunction<TKey, TIn1, TIn2, TOut> : BaseBroadcastProcessFunction
{
    /// <summary>
    /// This method is called for each element in the (non-broadcast) keyed stream.
    ///
    /// <para>It can output zero or more elements using the <see cref="ICollector{T}"/> parameter, query the
    /// current processing/event time, and also query and update the local keyed state. In addition, it can
    /// get a <see cref="ITimerService"/> for registering timers and querying the time. Finally, it has
    /// <b>read-only</b> access to the broadcast state. The context is only valid during the invocation of
    /// this method, do not store it.</para>
    /// </summary>
    /// <param name="value">The stream element.</param>
    /// <param name="ctx">A <see cref="ReadOnlyContext"/> that allows querying the timestamp of the element,
    /// querying the current processing/event time and iterating the broadcast state with <b>read-only</b>
    /// access. The context is only valid during the invocation of this method, do not store it.</param>
    /// <param name="output">The collector to emit resulting elements to</param>
    /// <exception cref="Exception">The function may throw exceptions which cause the streaming program to
    /// fail and go into recovery.</exception>
    public abstract void ProcessElement(TIn1 value, ReadOnlyContext ctx, ICollector<TOut> output);

    /// <summary>
    /// This method is called for each element in the broadcast stream.
    ///
    /// <para>It can output zero or more elements using the <see cref="ICollector{T}"/> parameter, query the
    /// current processing/event time, and also query and update the internal
    /// <see cref="IBroadcastState{TKey, TValue}"/>. In addition, it can register an
    /// <see cref="IKeyedStateFunction{TKey, TState}"/> to be applied to all keyed states on the local
    /// partition. These can be done through the provided <see cref="Context"/>. The context is only valid
    /// during the invocation of this method, do not store it.</para>
    /// </summary>
    /// <param name="value">The stream element.</param>
    /// <param name="ctx">A <see cref="Context"/> that allows querying the timestamp of the element, querying
    /// the current processing/event time and updating the broadcast state. In addition, it allows the
    /// registration of an <see cref="IKeyedStateFunction{TKey, TState}"/> to be applied to all keyed state
    /// with a given <see cref="StateDescriptor"/> on the local partition. The context is only valid during
    /// the invocation of this method, do not store it.</param>
    /// <param name="output">The collector to emit resulting elements to</param>
    /// <exception cref="Exception">The function may throw exceptions which cause the streaming program to
    /// fail and go into recovery.</exception>
    public abstract void ProcessBroadcastElement(TIn2 value, Context ctx, ICollector<TOut> output);

    /// <summary>Called when a timer set using <see cref="ITimerService"/> fires.</summary>
    /// <param name="timestamp">The timestamp of the firing timer.</param>
    /// <param name="ctx">An <see cref="OnTimerContext"/> that allows querying the timestamp of the firing
    /// timer, querying the current processing/event time, iterating the broadcast state with <b>read-only</b>
    /// access, querying the <see cref="TimeDomain"/> of the firing timer and getting a
    /// <see cref="ITimerService"/> for registering timers and querying the time. The context is only valid
    /// during the invocation of this method, do not store it.</param>
    /// <param name="output">The collector for returning result values.</param>
    /// <exception cref="Exception">This method may throw exceptions. Throwing an exception will cause the
    /// operation to fail and may trigger recovery.</exception>
    public virtual void OnTimer(long timestamp, OnTimerContext ctx, ICollector<TOut> output)
    {
        // the default implementation does nothing.
    }

    /// <summary>
    /// A <see cref="BaseBroadcastProcessFunction.Context"/> available to the broadcast side of a
    /// <c>BroadcastConnectedStream</c>.
    ///
    /// <para>Apart from the basic functionality of a <see cref="BaseBroadcastProcessFunction.Context"/>, this
    /// also allows to apply an <see cref="IKeyedStateFunction{TKey, TState}"/> to the (local) states of all
    /// active keys in the your backend.</para>
    /// </summary>
    public new abstract class Context : BaseBroadcastProcessFunction.Context
    {
        /// <summary>Applies the provided <paramref name="function"/> to the state associated with the
        /// provided <paramref name="stateDescriptor"/>.</summary>
        /// <param name="stateDescriptor">the descriptor of the state to be processed.</param>
        /// <param name="function">the function to be applied.</param>
        public abstract void ApplyToKeyedState<TState, TValue>(
            StateDescriptor<TState, TValue> stateDescriptor, IKeyedStateFunction<TKey, TState> function)
            where TState : IState;

        /// <inheritdoc cref="ApplyToKeyedState{TState, TValue}(StateDescriptor{TState, TValue},
        /// IKeyedStateFunction{TKey, TState})"/>
        public void ApplyToKeyedState<TState, TValue>(
            StateDescriptor<TState, TValue> stateDescriptor, Action<TKey, TState> function)
            where TState : IState =>
            ApplyToKeyedState(stateDescriptor, new DelegateKeyedStateFunction<TKey, TState>(function));
    }

    /// <summary>
    /// A <see cref="BaseBroadcastProcessFunction.ReadOnlyContext"/> available to the keyed stream side of a
    /// <c>BroadcastConnectedStream</c> (if any).
    ///
    /// <para>Apart from the basic functionality of a
    /// <see cref="BaseBroadcastProcessFunction.ReadOnlyContext"/>, this also allows to get a <b>read-only</b>
    /// <see cref="IEnumerable{T}"/> over the elements stored in the broadcast state and a
    /// <see cref="ITimerService"/> for querying time and registering timers.</para>
    /// </summary>
    public new abstract class ReadOnlyContext : BaseBroadcastProcessFunction.ReadOnlyContext
    {
        /// <summary>A <see cref="ITimerService"/> for querying time and registering timers.</summary>
        public abstract ITimerService TimerService { get; }

        /// <summary>The key of the element being processed, or of the firing timer.</summary>
        public abstract TKey CurrentKey { get; }
    }

    /// <summary>Information available in an invocation of <see cref="OnTimer"/>.</summary>
    public abstract class OnTimerContext : ReadOnlyContext
    {
        /// <summary>The <see cref="Api.TimeDomain"/> of the firing timer, i.e. if it is event or processing
        /// time timer.</summary>
        public abstract TimeDomain TimeDomain { get; }
    }
}
