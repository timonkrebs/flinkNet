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

namespace FlinkNet.Streaming.Api.Functions.Co;

/// <summary>
/// An <c>ICoMapFunction</c> implements a Map() transformation over two connected streams.
///
/// <para>The same instance of the transformation function is used to transform both of the connected streams.
/// That way, the stream transformations can share state.</para>
/// </summary>
/// <typeparam name="TIn1">Type of the first input.</typeparam>
/// <typeparam name="TIn2">Type of the second input.</typeparam>
/// <typeparam name="TOut">Output type.</typeparam>
[Public]
public interface ICoMapFunction<TIn1, TIn2, TOut> : IFunction
{
    /// <summary>This method is called for each element in the first of the connected streams.</summary>
    /// <param name="value">The stream element</param>
    /// <returns>The resulting element</returns>
    /// <exception cref="Exception">The function may throw exceptions which cause the streaming program to
    /// fail and go into recovery.</exception>
    TOut Map1(TIn1 value);

    /// <summary>This method is called for each element in the second of the connected streams.</summary>
    /// <param name="value">The stream element</param>
    /// <returns>The resulting element</returns>
    /// <exception cref="Exception">The function may throw exceptions which cause the streaming program to
    /// fail and go into recovery.</exception>
    TOut Map2(TIn2 value);
}
