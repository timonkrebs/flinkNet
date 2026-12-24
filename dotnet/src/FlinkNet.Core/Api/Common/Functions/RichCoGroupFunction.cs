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
/// Rich variant of the <see cref="ICoGroupFunction{TIn1, TIn2, TOut}"/>. As a
/// <see cref="IRichFunction"/>, it gives access to the <see cref="IRuntimeContext"/> and provides setup and
/// teardown methods: <see cref="IRichFunction.Open"/> and <see cref="IRichFunction.Close"/>.
/// </summary>
/// <typeparam name="TIn1">The type of the elements in the first input.</typeparam>
/// <typeparam name="TIn2">The type of the elements in the second input.</typeparam>
/// <typeparam name="TOut">The type of the result elements.</typeparam>
[Public]
public abstract class RichCoGroupFunction<TIn1, TIn2, TOut>
    : AbstractRichFunction, ICoGroupFunction<TIn1, TIn2, TOut>
{
    /// <inheritdoc/>
    public abstract void CoGroup(
        IEnumerable<TIn1> first, IEnumerable<TIn2> second, ICollector<TOut> output);
}
