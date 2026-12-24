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

namespace FlinkNet.Api.Common.Functions;

/// <summary>
/// Base interface for Map functions. Map functions take elements and transform them, element wise. A
/// Map function always produces a single result element for each input element. Typical applications are
/// parsing elements, converting data types, or projecting out fields. Operations that produce multiple
/// result elements from a single input element can be implemented using the
/// <see cref="IFlatMapFunction{TIn, TOut}"/>.
///
/// <para>The basic syntax for using a MapFunction is as follows:</para>
///
/// <code><![CDATA[
/// DataStream<X> input = ...;
///
/// DataStream<Y> result = input.Map(new MyMapFunction());
/// ]]></code>
/// </summary>
/// <typeparam name="TIn">Type of the input elements.</typeparam>
/// <typeparam name="TOut">Type of the returned elements.</typeparam>
[Public]
public interface IMapFunction<TIn, TOut> : IFunction
{
    /// <summary>The mapping method. Takes an element from the input data set and transforms it into exactly
    /// one element.</summary>
    /// <param name="value">The input value.</param>
    /// <returns>The transformed value</returns>
    /// <exception cref="Exception">This method may throw exceptions. Throwing an exception will cause the
    /// operation to fail and may trigger recovery.</exception>
    TOut Map(TIn value);
}
