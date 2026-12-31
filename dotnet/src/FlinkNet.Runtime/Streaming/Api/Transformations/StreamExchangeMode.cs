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

namespace FlinkNet.Streaming.Api.Transformations;

/// <summary>The data exchange mode between operators during StreamGraph generation.</summary>
[Internal]
public enum StreamExchangeMode
{
    /// <summary>Producer and consumer are online at the same time. Produced data is received by consumer
    /// immediately.</summary>
    Pipelined,

    /// <summary>The producer first produces its entire result and finishes. After that, the consumer is
    /// started and may consume the data.</summary>
    Batch,

    /// <summary>
    /// The consumer can start consuming data anytime as long as the producer has started producing.
    ///
    /// <para>This exchange mode is re-consumable.</para>
    /// </summary>
    HybridFull,

    /// <summary>
    /// The consumer can start consuming data anytime as long as the producer has started producing.
    ///
    /// <para>This exchange mode is not re-consumable.</para>
    /// </summary>
    HybridSelective,

    /// <summary>The exchange mode is undefined. It leaves it up to the framework to decide the exchange mode.
    /// The framework will pick one of <see cref="Batch"/> or <see cref="Pipelined"/> in the end.</summary>
    Undefined,
}
