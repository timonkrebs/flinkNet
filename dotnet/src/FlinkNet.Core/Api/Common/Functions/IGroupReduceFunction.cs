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
/// The interface for group reduce functions. GroupReduceFunctions process groups of elements. They may
/// aggregate them to a single value, or produce multiple result values for each group. The group may be
/// defined by sharing a common grouping key, or the group may simply be all elements of a data set.
///
/// <para>For a reduce functions that works incrementally by combining always two elements, see
/// <see cref="IReduceFunction{T}"/>.</para>
/// </summary>
/// <typeparam name="TIn">Type of the elements that this function processes.</typeparam>
/// <typeparam name="TOut">The type of the elements returned by the user-defined function.</typeparam>
[Public]
public interface IGroupReduceFunction<TIn, TOut> : IFunction
{
    /// <summary>The reduce method. The function receives one call per group of elements.</summary>
    /// <param name="values">All records that belong to the given input key.</param>
    /// <param name="output">The collector to hand results to.</param>
    /// <exception cref="Exception">This method may throw exceptions. Throwing an exception will cause the
    /// operation to fail and may trigger recovery.</exception>
    void Reduce(IEnumerable<TIn> values, ICollector<TOut> output);
}
