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
/// Interface for "mapPartition" functions. A "mapPartition" function is called a single time per data
/// partition receives an Iterable with data elements of that partition. It may return an arbitrary number
/// of data elements.
///
/// <para>This function is intended to provide enhanced flexibility in the processing of elements in a
/// partition. For most of the simple use cases, consider using the <see cref="IMapFunction{TIn, TOut}"/>
/// or <see cref="IFlatMapFunction{TIn, TOut}"/>.</para>
///
/// <para>The basic syntax for a MapPartitionFunction is as follows:</para>
///
/// <code><![CDATA[
/// DataStream<X> input = ...;
///
/// DataStream<Y> result = input.FullWindowPartition().MapPartition(new MyMapPartitionFunction());
/// ]]></code>
/// </summary>
/// <typeparam name="TIn">Type of the input elements.</typeparam>
/// <typeparam name="TOut">Type of the returned elements.</typeparam>
[Public]
public interface IMapPartitionFunction<TIn, TOut> : IFunction
{
    /// <summary>A user-implemented function that modifies or transforms an incoming object.</summary>
    /// <param name="values">All records for the mapper</param>
    /// <param name="output">The collector to hand results to.</param>
    /// <exception cref="Exception">This method may throw exceptions. Throwing an exception will cause the
    /// operation to fail and may trigger recovery.</exception>
    void MapPartition(IEnumerable<TIn> values, ICollector<TOut> output);
}
