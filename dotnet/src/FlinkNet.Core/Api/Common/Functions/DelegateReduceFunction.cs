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

namespace FlinkNet.Api.Common.Functions;

/// <summary>
/// A reduce function that calls a delegate.
///
/// <para>PORT NOTE: in Java, a lambda expression can be a <c>ReduceFunction</c>. In C#, it can only be a
/// delegate.</para>
/// </summary>
/// <typeparam name="T">Type of the elements that this function processes.</typeparam>
internal sealed class DelegateReduceFunction<T> : IReduceFunction<T>
{
    private readonly Func<T, T, T> _reduceFunction;

    public DelegateReduceFunction(Func<T, T, T> reduceFunction)
    {
        ArgumentNullException.ThrowIfNull(reduceFunction);
        _reduceFunction = reduceFunction;
    }

    public T Reduce(T value1, T value2) => _reduceFunction(value1, value2);
}
