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

namespace FlinkNet.Streaming.Api.Functions.Co;

/// <summary>
/// A function that processes elements of two keyed streams and produces a single output one.
///
/// <para>The function will be called for every element in the input streams and can produce zero or more
/// output elements. Contrary to the <see cref="ICoFlatMapFunction{TIn1, TIn2, TOut}"/>, this function can
/// also query the time (both event and processing) and set timers, through the provided
/// <see cref="Context"/>. When reacting to the firing of set timers the function can emit yet more
/// elements.</para>
///
/// <para>An example use-case for connected streams would be the application of a set of rules that change
/// over time (<c>stream A</c>) to the elements contained in another stream (stream <c>B</c>). The rules
/// contained in <c>stream A</c> can be stored in the state and wait for new elements to arrive on <c>stream
/// B</c>. Upon reception of a new element on <c>stream B</c>, the function can now apply the previously
/// stored rules to the element and directly emit a result, and/or register a timer that will trigger an
/// action in the future.</para>
/// </summary>
/// <typeparam name="TKey">Type of the key.</typeparam>
/// <typeparam name="TIn1">Type of the first input.</typeparam>
/// <typeparam name="TIn2">Type of the second input.</typeparam>
/// <typeparam name="TOut">Output type.</typeparam>
[PublicEvolving]
public abstract class KeyedCoProcessFunction<TKey, TIn1, TIn2, TOut> : AbstractRichFunction
{
    /// <summary>
    /// This method is called for each element in the first of the connected streams.
    ///
    /// <para>This function can output zero or more elements using the <see cref="ICollector{T}"/> parameter
    /// and also update internal state or set timers using the <see cref="Context"/> parameter.</para>
    /// </summary>
    /// <param name="value">The stream element</param>
    /// <param name="ctx">A <see cref="Context"/> that allows querying the timestamp of the element and
    /// getting a <see cref="ITimerService"/> for registering timers and querying the time. The context is
    /// only valid during the invocation of this method, do not store it.</param>
    /// <param name="output">The collector to emit resulting elements to</param>
    /// <exception cref="Exception">The function may throw exceptions which cause the streaming program to
    /// fail and go into recovery.</exception>
    public abstract void ProcessElement1(TIn1 value, Context ctx, ICollector<TOut> output);

    /// <summary>
    /// This method is called for each element in the second of the connected streams.
    ///
    /// <para>This function can output zero or more elements using the <see cref="ICollector{T}"/> parameter
    /// and also update internal state or set timers using the <see cref="Context"/> parameter.</para>
    /// </summary>
    /// <param name="value">The stream element</param>
    /// <param name="ctx">A <see cref="Context"/> that allows querying the timestamp of the element and
    /// getting a <see cref="ITimerService"/> for registering timers and querying the time. The context is
    /// only valid during the invocation of this method, do not store it.</param>
    /// <param name="output">The collector to emit resulting elements to</param>
    /// <exception cref="Exception">The function may throw exceptions which cause the streaming program to
    /// fail and go into recovery.</exception>
    public abstract void ProcessElement2(TIn2 value, Context ctx, ICollector<TOut> output);

    /// <summary>Called when a timer set using <see cref="ITimerService"/> fires.</summary>
    /// <param name="timestamp">The timestamp of the firing timer.</param>
    /// <param name="ctx">An <see cref="OnTimerContext"/> that allows querying the timestamp of the firing
    /// timer, querying the <see cref="TimeDomain"/> of the firing timer and getting a
    /// <see cref="ITimerService"/> for registering timers and querying the time. The context is only valid
    /// during the invocation of this method, do not store it.</param>
    /// <param name="output">The collector for returning result values.</param>
    /// <exception cref="Exception">This method may throw exceptions. Throwing an exception will cause the
    /// operation to fail and may trigger recovery.</exception>
    public virtual void OnTimer(long timestamp, OnTimerContext ctx, ICollector<TOut> output)
    {
    }

    /// <summary>Information available in an invocation of <see cref="ProcessElement1"/>/
    /// <see cref="ProcessElement2"/> or <see cref="OnTimer"/>.</summary>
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
