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
/// Rich variant of the <see cref="IAggregateFunction{TIn, TAcc, TOut}"/>. As a
/// <see cref="IRichFunction"/>, it gives access to the <see cref="IRuntimeContext"/> and provides setup and
/// teardown methods: <see cref="IRichFunction.Open"/> and <see cref="IRichFunction.Close"/>.
/// </summary>
/// <typeparam name="TIn">The type of the values that are aggregated (input values)</typeparam>
/// <typeparam name="TAcc">The type of the accumulator (intermediate aggregate state).</typeparam>
/// <typeparam name="TOut">The type of the aggregated result</typeparam>
[PublicEvolving]
public abstract class RichAggregateFunction<TIn, TAcc, TOut>
    : AbstractRichFunction, IAggregateFunction<TIn, TAcc, TOut>
{
    /// <inheritdoc/>
    public abstract TAcc CreateAccumulator();

    /// <inheritdoc/>
    public abstract TAcc Add(TIn value, TAcc accumulator);

    /// <inheritdoc/>
    public abstract TOut GetResult(TAcc accumulator);

    /// <inheritdoc/>
    public abstract TAcc Merge(TAcc a, TAcc b);
}
