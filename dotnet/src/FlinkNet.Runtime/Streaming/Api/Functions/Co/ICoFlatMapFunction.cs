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
/// An <c>ICoFlatMapFunction</c> implements a flat-map transformation over two connected streams.
///
/// <para>The same instance of the transformation function is used to transform both of the connected streams.
/// That way, the stream transformations can share state.</para>
///
/// <para>An example for the use of connected streams would be to apply rules that change over time onto
/// elements of a stream. One of the connected streams has the rules, the other stream the elements to apply
/// the rules to. The operation on the connected stream maintains the current set of rules in the state. It
/// may receive either a rule update (from the first stream) and update the state, or a data element (from the
/// second stream) and apply the rules in the state to the element. The result of applying the rules would be
/// emitted.</para>
/// </summary>
/// <typeparam name="TIn1">Type of the first input.</typeparam>
/// <typeparam name="TIn2">Type of the second input.</typeparam>
/// <typeparam name="TOut">Output type.</typeparam>
[Public]
public interface ICoFlatMapFunction<TIn1, TIn2, TOut> : IFunction
{
    /// <summary>This method is called for each element in the first of the connected streams.</summary>
    /// <param name="value">The stream element</param>
    /// <param name="output">The collector to emit resulting elements to</param>
    /// <exception cref="Exception">The function may throw exceptions which cause the streaming program to
    /// fail and go into recovery.</exception>
    void FlatMap1(TIn1 value, ICollector<TOut> output);

    /// <summary>This method is called for each element in the second of the connected streams.</summary>
    /// <param name="value">The stream element</param>
    /// <param name="output">The collector to emit resulting elements to</param>
    /// <exception cref="Exception">The function may throw exceptions which cause the streaming program to
    /// fail and go into recovery.</exception>
    void FlatMap2(TIn2 value, ICollector<TOut> output);
}
