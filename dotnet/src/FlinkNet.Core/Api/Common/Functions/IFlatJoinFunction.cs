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
using FlinkNet.Util;

namespace FlinkNet.Api.Common.Functions;

/// <summary>
/// Interface for Join functions. Joins combine two data streams by joining their elements on specified
/// keys. This function is called with each pair of joining elements.
///
/// <para>This particular variant of the join function supports to return zero, one, or more result values
/// per pair of joining values.</para>
///
/// <para>The joins follow strictly the semantics of an "inner join" in SQL, meaning that elements are
/// filtered out if their key is not contained in the other data stream.</para>
///
/// <para>The basic syntax for using Join on two data streams is as follows:</para>
///
/// <code><![CDATA[
/// DataStream<X> stream1 = ...;
/// DataStream<Y> stream2 = ...;
///
/// stream1.Join(stream2)
///     .Where(<key-definition>)
///     .EqualTo(<key-definition>)
///     .Window(<windowAssigner>)
///     .Apply(new MyFlatJoinFunction());
/// ]]></code>
///
/// <para><c>stream1</c> is here considered the first input, <c>stream2</c> the second input.</para>
///
/// <para>Note: You can use a <see cref="ICoGroupFunction{TIn1, TIn2, TOut}"/> to perform an outer
/// join.</para>
/// </summary>
/// <typeparam name="TIn1">The type of the elements in the first input.</typeparam>
/// <typeparam name="TIn2">The type of the elements in the second input.</typeparam>
/// <typeparam name="TOut">The type of the result elements.</typeparam>
[Public]
public interface IFlatJoinFunction<TIn1, TIn2, TOut> : IFunction
{
    /// <summary>The join method, called once per joined pair of elements.</summary>
    /// <param name="first">The element from first input.</param>
    /// <param name="second">The element from second input.</param>
    /// <param name="output">The collector used to return zero, one, or more elements.</param>
    /// <exception cref="Exception">This method may throw exceptions. Throwing an exception will cause the
    /// operation to fail and may trigger recovery.</exception>
    void Join(TIn1 first, TIn2 second, ICollector<TOut> output);
}
