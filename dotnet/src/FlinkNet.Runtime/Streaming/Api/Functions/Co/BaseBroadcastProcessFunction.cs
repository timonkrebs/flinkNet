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
using FlinkNet.Api.Common.State;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Api.Functions.Co;

/// <summary>The base class containing the functionality available to all broadcast process function. These
/// include the <see cref="BroadcastProcessFunction{TIn1, TIn2, TOut}"/> and the
/// <see cref="KeyedBroadcastProcessFunction{TKey, TIn1, TIn2, TOut}"/>.</summary>
[PublicEvolving]
public abstract class BaseBroadcastProcessFunction : AbstractRichFunction
{
    /// <summary>
    /// The base context available to all methods in a broadcast process function. This include
    /// <see cref="BroadcastProcessFunction{TIn1, TIn2, TOut}"/>s and
    /// <see cref="KeyedBroadcastProcessFunction{TKey, TIn1, TIn2, TOut}"/>s.
    ///
    /// <para>PORT NOTE: this class is not visible in Java, but in .NET a public class can only have a public
    /// base class. Nobody else can derive from it.</para>
    /// </summary>
    public abstract class BaseContext
    {
        private protected BaseContext()
        {
        }

        /// <summary>
        /// Timestamp of the element currently being processed or timestamp of a firing timer.
        ///
        /// <para>This might be null, depending on the stream's watermark strategy.</para>
        /// </summary>
        public abstract long? Timestamp { get; }

        /// <summary>Emits a record to the side output identified by the <see cref="OutputTag{T}"/>.</summary>
        /// <param name="outputTag">the <c>OutputTag</c> that identifies the side output to emit to.</param>
        /// <param name="value">The record to emit.</param>
        public abstract void Output<TSide>(OutputTag<TSide> outputTag, TSide value);

        /// <summary>Returns the current processing time.</summary>
        public abstract long CurrentProcessingTime();

        /// <summary>Returns the current event-time watermark.</summary>
        public abstract long CurrentWatermark();
    }

    /// <summary>
    /// A base <see cref="BaseContext"/> available to the broadcasted stream side of a
    /// <c>BroadcastConnectedStream</c>.
    ///
    /// <para>Apart from the basic functionality of a <see cref="BaseContext"/>, this also allows to get and
    /// update the elements stored in the <see cref="IBroadcastState{TKey, TValue}"/>. In other words, it
    /// gives read/write access to the broadcast state.</para>
    /// </summary>
    public abstract class Context : BaseContext
    {
        /// <summary>Fetches the <see cref="IBroadcastState{TKey, TValue}"/> with the specified
        /// name.</summary>
        /// <param name="stateDescriptor">the <see cref="MapStateDescriptor{TKey, TValue}"/> of the state to
        /// be fetched.</param>
        /// <returns>The required <see cref="IBroadcastState{TKey, TValue}"/>.</returns>
        public abstract IBroadcastState<TKey, TValue> GetBroadcastState<TKey, TValue>(
            MapStateDescriptor<TKey, TValue> stateDescriptor)
            where TKey : notnull;
    }

    /// <summary>
    /// A <see cref="BaseContext"/> available to the non-broadcasted stream side of a
    /// <c>BroadcastConnectedStream</c>.
    ///
    /// <para>Apart from the basic functionality of a <see cref="BaseContext"/>, this also allows to get a
    /// <b>read-only</b> <see cref="IEnumerable{T}"/> over the elements stored in the broadcast state.</para>
    /// </summary>
    public abstract class ReadOnlyContext : BaseContext
    {
        /// <summary>Fetches a read-only view of the broadcast state with the specified name.</summary>
        /// <param name="stateDescriptor">the <see cref="MapStateDescriptor{TKey, TValue}"/> of the state to
        /// be fetched.</param>
        /// <returns>The required read-only view of the broadcast state.</returns>
        public abstract IReadOnlyBroadcastState<TKey, TValue> GetBroadcastState<TKey, TValue>(
            MapStateDescriptor<TKey, TValue> stateDescriptor)
            where TKey : notnull;
    }
}
