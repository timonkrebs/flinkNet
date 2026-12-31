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
/// A function that processes two joined elements and produces a single output one.
///
/// <para>This function will get called for every joined pair of elements the joined two streams. The
/// timestamp of the joined pair as well as the timestamp of the left element and the right element can be
/// accessed through the <see cref="Context"/>.</para>
/// </summary>
/// <typeparam name="TIn1">Type of the first input</typeparam>
/// <typeparam name="TIn2">Type of the second input</typeparam>
/// <typeparam name="TOut">Type of the output</typeparam>
[PublicEvolving]
public abstract class ProcessJoinFunction<TIn1, TIn2, TOut> : AbstractRichFunction
{
    /// <summary>This method is called for each joined pair of elements. It can output zero or more elements
    /// through the provided <see cref="ICollector{T}"/> and has access to the timestamps of the joined
    /// elements and the result through the <see cref="Context"/>.</summary>
    /// <param name="left">The left element of the joined pair.</param>
    /// <param name="right">The right element of the joined pair.</param>
    /// <param name="ctx">A context that allows querying the timestamps of the left, right and joined pair. In
    /// addition, this context allows to emit elements on a side output.</param>
    /// <param name="output">The collector to emit resulting elements to.</param>
    /// <exception cref="Exception">This function may throw exceptions which cause the streaming program to
    /// fail and go in recovery mode.</exception>
    public abstract void ProcessElement(TIn1 left, TIn2 right, Context ctx, ICollector<TOut> output);

    /// <summary>The context that is available during an invocation of <see cref="ProcessElement"/>. It gives
    /// access to the timestamps of the left element in the joined pair, the right one, and that of the joined
    /// pair. In addition, this context allows to emit elements on a side output.</summary>
    public abstract class Context
    {
        /// <summary>The timestamp of the left element of a joined pair</summary>
        public abstract long LeftTimestamp { get; }

        /// <summary>The timestamp of the right element of a joined pair</summary>
        public abstract long RightTimestamp { get; }

        /// <summary>The timestamp of the joined pair.</summary>
        public abstract long Timestamp { get; }

        /// <summary>Emits a record to the side output identified by the <see cref="OutputTag{T}"/>.</summary>
        /// <param name="outputTag">The output tag that identifies the side output to emit to</param>
        /// <param name="value">The record to emit</param>
        public abstract void Output<TSide>(OutputTag<TSide> outputTag, TSide value);
    }
}
