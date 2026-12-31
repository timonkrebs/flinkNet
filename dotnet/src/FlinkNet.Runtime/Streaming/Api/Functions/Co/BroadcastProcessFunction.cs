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
using FlinkNet.Util;

namespace FlinkNet.Streaming.Api.Functions.Co;

/// <summary>
/// A function to be applied to a <c>BroadcastConnectedStream</c> that connects a <c>BroadcastStream</c>, i.e.
/// a stream with broadcast state, with a <b>non-keyed</b> <c>DataStream</c>.
///
/// <para>The stream with the broadcast state can be created using the
/// <c>stream.Broadcast(MapStateDescriptor)</c> method.</para>
///
/// <para>The user has to implement two methods:</para>
/// <list type="number">
/// <item><description>the <see cref="ProcessBroadcastElement"/> which will be applied to each element in the
/// broadcast side</description></item>
/// <item><description>and the <see cref="ProcessElement"/> which will be applied to the non-broadcasted/keyed
/// side.</description></item>
/// </list>
///
/// <para>The <c>ProcessBroadcastElement()</c> takes as argument (among others) a context that allows it to
/// read/write to the broadcast state, while the <c>ProcessElement()</c> has read-only access to the broadcast
/// state.</para>
/// </summary>
/// <typeparam name="TIn1">The input type of the non-broadcast side.</typeparam>
/// <typeparam name="TIn2">The input type of the broadcast side.</typeparam>
/// <typeparam name="TOut">The output type of the operator.</typeparam>
[PublicEvolving]
public abstract class BroadcastProcessFunction<TIn1, TIn2, TOut> : BaseBroadcastProcessFunction
{
    /// <summary>
    /// This method is called for each element in the (non-broadcast) data stream.
    ///
    /// <para>This function can output zero or more elements using the <see cref="ICollector{T}"/> parameter,
    /// query the current processing/event time, and also query and update the local keyed state. Finally, it
    /// has <b>read-only</b> access to the broadcast state. The context is only valid during the invocation of
    /// this method, do not store it.</para>
    /// </summary>
    /// <param name="value">The stream element.</param>
    /// <param name="ctx">A <see cref="ReadOnlyContext"/> that allows querying the timestamp of the element,
    /// querying the current processing/event time and reading the broadcast state. The context is only valid
    /// during the invocation of this method, do not store it.</param>
    /// <param name="output">The collector to emit resulting elements to</param>
    /// <exception cref="Exception">The function may throw exceptions which cause the streaming program to
    /// fail and go into recovery.</exception>
    public abstract void ProcessElement(TIn1 value, ReadOnlyContext ctx, ICollector<TOut> output);

    /// <summary>
    /// This method is called for each element in the broadcast stream.
    ///
    /// <para>This function can output zero or more elements using the <see cref="ICollector{T}"/> parameter,
    /// query the current processing/event time, and also query and update the internal
    /// <see cref="IBroadcastState{TKey, TValue}"/>. These can be done through the provided
    /// <see cref="Context"/>. The context is only valid during the invocation of this method, do not store
    /// it.</para>
    /// </summary>
    /// <param name="value">The stream element.</param>
    /// <param name="ctx">A <see cref="Context"/> that allows querying the timestamp of the element, querying
    /// the current processing/event time and updating the broadcast state. The context is only valid during
    /// the invocation of this method, do not store it.</param>
    /// <param name="output">The collector to emit resulting elements to</param>
    /// <exception cref="Exception">The function may throw exceptions which cause the streaming program to
    /// fail and go into recovery.</exception>
    public abstract void ProcessBroadcastElement(TIn2 value, Context ctx, ICollector<TOut> output);

    /// <summary>A <see cref="BaseBroadcastProcessFunction.Context"/> available to the broadcast side of a
    /// <c>BroadcastConnectedStream</c>.</summary>
    public new abstract class Context : BaseBroadcastProcessFunction.Context
    {
    }

    /// <summary>A <see cref="BaseBroadcastProcessFunction.ReadOnlyContext"/> available to the non-keyed side
    /// of a <c>BroadcastConnectedStream</c> (if any).</summary>
    public new abstract class ReadOnlyContext : BaseBroadcastProcessFunction.ReadOnlyContext
    {
    }
}
