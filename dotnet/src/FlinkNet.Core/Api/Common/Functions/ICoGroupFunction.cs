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
/// The interface for CoGroup functions. CoGroup functions combine two data streams by first grouping each
/// data stream after a key and then "joining" the groups by calling this function with the two streams for
/// each key. If a key is present in only one of the two inputs, it may be that one of the groups is empty.
///
/// <para>The basic syntax for using CoGroup on two data streams is as follows:</para>
///
/// <code><![CDATA[
/// DataStream<X> stream1 = ...;
/// DataStream<Y> stream2 = ...;
///
/// stream1.CoGroup(stream2)
///     .Where(<key-definition>)
///     .EqualTo(<key-definition>)
///     .Window(<windowAssigner>)
///     .Apply(new MyCoGroupFunction());
/// ]]></code>
///
/// <para><c>stream1</c> is here considered the first input, <c>stream2</c> the second input.</para>
///
/// <para>Some keys may only be contained in one of the two original data streams. In that case, the
/// CoGroup function is invoked with in empty input for the side of the data stream that did not contain
/// elements with that specific key.</para>
/// </summary>
/// <typeparam name="TIn1">The data type of the first input data stream.</typeparam>
/// <typeparam name="TIn2">The data type of the second input data stream.</typeparam>
/// <typeparam name="TOut">The data type of the returned elements.</typeparam>
[Public]
public interface ICoGroupFunction<TIn1, TIn2, TOut> : IFunction
{
    /// <summary>This method must be implemented to provide a user implementation of a coGroup. It is called
    /// for each pair of element groups where the elements share the same key.</summary>
    /// <param name="first">The records from the first input.</param>
    /// <param name="second">The records from the second.</param>
    /// <param name="output">A collector to return elements.</param>
    /// <exception cref="Exception">The function may throw Exceptions, which will cause the program to
    /// cancel, and may trigger the recovery logic.</exception>
    void CoGroup(IEnumerable<TIn1> first, IEnumerable<TIn2> second, ICollector<TOut> output);
}
