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

using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.State;

namespace FlinkNet.Runtime.State.Ttl;

/// <summary>This class wraps reducing function with TTL logic.</summary>
/// <param name="originalReduceFunction">The function of the user.</param>
/// <param name="config">The configuration of the state.</param>
/// <param name="timeProvider">The current time.</param>
/// <typeparam name="T">The type of the user value of reducing state with TTL</typeparam>
public sealed class TtlReduceFunction<T>(
    IReduceFunction<T> originalReduceFunction, StateTtlConfig config, ITtlTimeProvider timeProvider)
    : AbstractTtlDecorator<IReduceFunction<T>>(originalReduceFunction, config, timeProvider),
        IReduceFunction<TtlValue<T>>
{
    /// <summary>
    /// Reduces two values, and ignores one that has expired.
    ///
    /// <para>PORT NOTE: if both have expired, the result is one of them, so that the state is still expired.
    /// Java returns null. If expired state is merged into a namespace whose state has expired as well, the
    /// state backend stores this null, and the next checkpoint fails.</para>
    /// </summary>
    public TtlValue<T> Reduce(TtlValue<T> value1, TtlValue<T> value2)
    {
        bool isVisible1 = IsVisible(value1);
        bool isVisible2 = IsVisible(value2);
        return isVisible1 && isVisible2
            ? WrapWithTs(Original.Reduce(value1.UserValue, value2.UserValue))
            : isVisible1 ? RewrapWithNewTs(value1)
            : isVisible2 ? RewrapWithNewTs(value2)
            : value2;
    }
}
