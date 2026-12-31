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
using FlinkNet.Api.Common.Functions;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Api.Functions;

/// <summary>
/// A keyed function that processes elements of a stream.
///
/// <para>For every element in the input stream <see cref="ProcessElement"/> is invoked. This can produce zero
/// or more elements as output. Implementations can also query the time and set timers through the provided
/// <see cref="Context"/>. For firing timers <see cref="OnTimer"/> will be invoked. This can again produce
/// zero or more elements as output and register further timers.</para>
///
/// <para><b>NOTE:</b> Access to keyed state and timers (which are also scoped to a key) is only available if
/// the <c>KeyedProcessFunction</c> is applied on a <c>KeyedStream</c>.</para>
///
/// <para><b>NOTE:</b> A <c>KeyedProcessFunction</c> is always an <see cref="IRichFunction"/>. Therefore,
/// access to the <see cref="IRuntimeContext"/> is always available and setup and teardown methods can be
/// implemented. See <see cref="IRichFunction.Open"/> and <see cref="IRichFunction.Close"/>.</para>
/// </summary>
/// <typeparam name="TKey">Type of the key.</typeparam>
/// <typeparam name="TIn">Type of the input elements.</typeparam>
/// <typeparam name="TOut">Type of the output elements.</typeparam>
[PublicEvolving]
public abstract class KeyedProcessFunction<TKey, TIn, TOut> : AbstractRichFunction
{
    /// <summary>
    /// Process one element from the input stream.
    ///
    /// <para>This function can output zero or more elements using the <see cref="ICollector{T}"/> parameter
    /// and also update internal state or set timers using the <see cref="Context"/> parameter.</para>
    /// </summary>
    /// <param name="value">The input value.</param>
    /// <param name="ctx">A <see cref="Context"/> that allows querying the timestamp of the element and
    /// getting a <see cref="ITimerService"/> for registering timers and querying the time. The context is
    /// only valid during the invocation of this method, do not store it.</param>
    /// <param name="output">The collector for returning result values.</param>
    /// <exception cref="Exception">This method may throw exceptions. Throwing an exception will cause the
    /// operation to fail and may trigger recovery.</exception>
    public abstract void ProcessElement(TIn value, Context ctx, ICollector<TOut> output);

    /// <summary>Called when a timer set using <see cref="ITimerService"/> fires.</summary>
    /// <param name="timestamp">The timestamp of the firing timer.</param>
    /// <param name="ctx">An <see cref="OnTimerContext"/> that allows querying the timestamp, the
    /// <see cref="TimeDomain"/>, and the key of the firing timer and getting a <see cref="ITimerService"/>
    /// for registering timers and querying the time. The context is only valid during the invocation of this
    /// method, do not store it.</param>
    /// <param name="output">The collector for returning result values.</param>
    /// <exception cref="Exception">This method may throw exceptions. Throwing an exception will cause the
    /// operation to fail and may trigger recovery.</exception>
    public virtual void OnTimer(long timestamp, OnTimerContext ctx, ICollector<TOut> output)
    {
    }

    /// <summary>Information available in an invocation of <see cref="ProcessElement"/> or
    /// <see cref="OnTimer"/>.</summary>
    public abstract class Context
    {
        /// <summary>
        /// Timestamp of the element currently being processed or timestamp of a firing timer.
        ///
        /// <para>This might be null, depending on the stream's watermark strategy.</para>
        /// </summary>
        public abstract long? Timestamp { get; }

        /// <summary>A <see cref="ITimerService"/> for querying time and registering timers.</summary>
        public abstract ITimerService TimerService { get; }

        /// <summary>Emits a record to the side output identified by the <see cref="OutputTag{T}"/>.</summary>
        /// <param name="outputTag">the <c>OutputTag</c> that identifies the side output to emit to.</param>
        /// <param name="value">The record to emit.</param>
        public abstract void Output<TSide>(OutputTag<TSide> outputTag, TSide value);

        /// <summary>The key of the element being processed, or of the firing timer.</summary>
        public abstract TKey CurrentKey { get; }
    }

    /// <summary>Information available in an invocation of <see cref="OnTimer"/>.</summary>
    public abstract class OnTimerContext : Context
    {
        /// <summary>The <see cref="Api.TimeDomain"/> of the firing timer.</summary>
        public abstract TimeDomain TimeDomain { get; }
    }
}
